import {
  type BeforeApplicationShutdown,
  Inject,
  Injectable,
  Logger,
  type OnApplicationBootstrap,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { ExportCleanupConfig } from '../../config/configuration.js';
import {
  EXPORT_STORAGE,
  type ExportStorage,
  type StoredExportFile,
} from '../../infrastructure/storage/export-storage.js';
import { ExportStatus } from '../../modules/exports/export-status.enum.js';
import {
  type ExpiredExportCursor,
  type ExpiredFileRemoval,
  ExportsRepository,
} from '../../modules/exports/exports.repository.js';
import { classifyExportFailure } from './export-failure.classifier.js';

/** Leftover files are looked for at most this often (a directory scan). */
export const ORPHAN_SWEEP_INTERVAL_MS = 15 * 60_000;

/**
 * Exports whose leftover CSV file (`<id>.csv`) may be deleted: they can never
 * be downloaded. Pending, Processing and Completed files are never touched.
 */
const ORPHAN_FINAL_FILE_STATUSES: readonly ExportStatus[] = [
  ExportStatus.Failed,
  ExportStatus.Expired,
];

/**
 * Exports whose leftover temporary file may be deleted: any state except
 * Processing, the only state in which a worker writes one. A Processing
 * export's temporary file (possibly of a crashed worker) is left alone: there
 * is no stuck-export recovery yet.
 */
const ORPHAN_TEMPORARY_FILE_STATUSES: readonly ExportStatus[] = [
  ExportStatus.Pending,
  ExportStatus.Completed,
  ExportStatus.Failed,
  ExportStatus.Expired,
];

/**
 * Exports whose permanent delete failure has been reported at most this
 * many at once (the set is cleared when full; they are then reported again).
 */
const MAX_REPORTED_PERMANENT_FAILURES = 10_000;

/** Counters of one cleanup run (also logged). */
export interface CleanupRunSummary {
  /** Completed exports found past expires_at. */
  expiredFound: number;
  /** Their files deleted by this run. */
  filesDeleted: number;
  /** Their files already gone (or no file key): expired without deletion. */
  filesMissing: number;
  /** Their files that could not be deleted: left Completed, retried later. */
  deleteFailures: number;
  /** Exports moved Completed -> Expired. */
  markedExpired: number;
  /** Found, but locked by another cleanup or no longer eligible. */
  skipped: number;
  /** Leftover files deleted (temporary files and CSVs of Failed/Expired). */
  orphanFilesDeleted: number;
  /** Leftover files that could not be deleted (retried later). */
  orphanDeleteFailures: number;
  /** false if the run stopped on an unexpected error (e.g. database down). */
  succeeded: boolean;
}

function newSummary(): CleanupRunSummary {
  return {
    expiredFound: 0,
    filesDeleted: 0,
    filesMissing: 0,
    deleteFailures: 0,
    markedExpired: 0,
    skipped: 0,
    orphanFilesDeleted: 0,
    orphanDeleteFailures: 0,
    succeeded: true,
  };
}

function describe(error: unknown): string {
  if (error instanceof Error) {
    const code = (error as NodeJS.ErrnoException).code;
    return code === undefined ? error.message : `${code}: ${error.message}`;
  }
  return String(error);
}

/**
 * Expiration cleanup. Every EXPORT_CLEANUP_INTERVAL_MS:
 *
 * 1. Expire: Completed exports with `expires_at <= now()` are read in
 *    (expires_at, id) keyset batches of EXPORT_CLEANUP_BATCH_SIZE ids. Each
 *    is handled in its own short transaction (ExportsRepository.expireOnce):
 *    row lock with SKIP LOCKED, delete its file, set Expired. A file that is
 *    already missing still expires the export; a file that cannot be deleted
 *    leaves the export Completed for the next run, and the keyset moves past
 *    it, so a run never loops on it.
 * 2. Orphan sweep (at most every ORPHAN_SWEEP_INTERVAL_MS): files of this
 *    storage left behind by an interrupted worker (`*.tmp` of an export that
 *    is no longer Processing, `<id>.csv` of a Failed or Expired export),
 *    unmodified for EXPORT_ORPHAN_FILE_MIN_AGE_MS, are deleted under the
 *    export's row lock. Files of exports unknown to this database are left
 *    alone (the directory might be shared), as is anything not named like an
 *    export file.
 *
 * It runs only in the Export Worker process (the API never deletes files),
 * after the application has started. Any number of worker processes may run
 * it: row locks with SKIP LOCKED make sure no export is handled by two at
 * once; EXPORT_CLEANUP_ENABLED=false turns it off in a process. Runs are
 * sequential (the next is scheduled when one ends); an error is logged and
 * the next run starts over, so every step is safe to repeat.
 */
@Injectable()
export class ExportCleanupTask
  implements OnApplicationBootstrap, BeforeApplicationShutdown
{
  private readonly logger = new Logger(ExportCleanupTask.name);
  private readonly config: ExportCleanupConfig;
  private timer: NodeJS.Timeout | null = null;
  private running: Promise<unknown> | null = null;
  private stopped = false;
  private lastSweepAt: number | null = null;
  /**
   * Exports whose file deletion failed permanently and has been logged as
   * an error; later failures of the same export are logged at debug level.
   */
  private readonly reportedPermanentFailures = new Set<string>();

  constructor(
    configService: ConfigService,
    private readonly exportsRepository: ExportsRepository,
    @Inject(EXPORT_STORAGE) private readonly files: ExportStorage,
  ) {
    this.config =
      configService.getOrThrow<ExportCleanupConfig>('exportCleanup');
  }

  onApplicationBootstrap(): void {
    if (!this.config.enabled) {
      this.logger.log('Export cleanup is disabled in this process.');
      return;
    }
    this.logger.log(
      `Export cleanup scheduled every ${this.config.intervalMs} ms ` +
        `(batch ${this.config.batchSize}).`,
    );
    // First run right away: expirations that passed while no worker ran.
    this.scheduleNextRun(0);
  }

  async beforeApplicationShutdown(): Promise<void> {
    this.stopped = true;
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    // A run stops between two exports (each is one short transaction).
    await this.running;
  }

  /**
   * One cleanup run. Never throws: an unexpected error (for example
   * PostgreSQL unavailable) ends the run, is logged, and the next run starts
   * again from the beginning.
   */
  async runOnce(
    options: { sweepOrphans?: boolean } = {},
  ): Promise<CleanupRunSummary> {
    const startedAt = Date.now();
    const summary = newSummary();
    this.logger.debug('Export cleanup run started.');
    try {
      await this.expireExports(summary);
      const sweepDue =
        this.lastSweepAt === null ||
        startedAt - this.lastSweepAt >= ORPHAN_SWEEP_INTERVAL_MS;
      if (!this.stopped && (options.sweepOrphans ?? sweepDue)) {
        this.lastSweepAt = startedAt;
        await this.sweepOrphanFiles(summary);
      }
    } catch (error) {
      summary.succeeded = false;
      this.logger.error(
        `Export cleanup run stopped by an error: ${describe(error)}`,
        error instanceof Error ? error.stack : undefined,
      );
    }
    this.logSummary(summary, Date.now() - startedAt);
    return summary;
  }

  private async expireExports(summary: CleanupRunSummary): Promise<void> {
    let cursor: ExpiredExportCursor | null = null;
    while (!this.stopped) {
      const candidates = await this.exportsRepository.findExpiredCompleted(
        cursor,
        this.config.batchSize,
      );
      summary.expiredFound += candidates.length;
      for (const candidate of candidates) {
        if (this.stopped) {
          return;
        }
        const removal = await this.exportsRepository.expireOnce(
          candidate.id,
          (fileKey) => this.removeExpiredFile(candidate.id, fileKey),
        );
        this.count(summary, candidate.id, removal);
      }
      if (candidates.length < this.config.batchSize) {
        return;
      }
      cursor = candidates[candidates.length - 1].cursor;
    }
  }

  /**
   * Deletes an expired export's file. "Missing" (or no file key) lets the
   * export expire; any other failure keeps it Completed and is logged.
   * Never throws: one bad file must not stop the run.
   */
  private async removeExpiredFile(
    exportId: string,
    fileKey: string | null,
  ): Promise<ExpiredFileRemoval> {
    if (fileKey === null) {
      return 'missing';
    }
    try {
      const removal = await this.files.delete(fileKey);
      this.reportedPermanentFailures.delete(exportId);
      return removal;
    } catch (error) {
      this.reportDeleteFailure(
        exportId,
        'its expired file (it stays Completed, and is no longer downloadable)',
        error,
      );
      return 'failed';
    }
  }

  /**
   * Logs a failed deletion. Every run tries again, so the deletion succeeds
   * as soon as the cause is gone (deletion is safe to repeat):
   * - transient (e.g. S3 throttling, a timeout, a busy file): a warning.
   * - permanent or unclassified (e.g. S3 AccessDenied): retrying alone does
   *   not fix it, an operator has to. Logged once per export as an error,
   *   then at debug level, so a lasting problem does not flood the log; the
   *   run summary still counts the failure every run.
   */
  private reportDeleteFailure(
    exportId: string,
    what: string,
    error: unknown,
  ): void {
    const { category, reason } = classifyExportFailure(error);
    const message =
      `Export ${exportId}: could not delete ${what} ` +
      `(${category}: ${reason}); retried in the next run: ${describe(error)}`;
    if (category === 'transient') {
      this.logger.warn(message);
      return;
    }
    if (this.reportedPermanentFailures.has(exportId)) {
      this.logger.debug(message);
      return;
    }
    if (
      this.reportedPermanentFailures.size >= MAX_REPORTED_PERMANENT_FAILURES
    ) {
      this.reportedPermanentFailures.clear();
    }
    this.reportedPermanentFailures.add(exportId);
    this.logger.error(
      `${message}. Retrying will not succeed until the cause (e.g. storage ` +
        'permissions or configuration) is fixed.',
    );
  }

  private count(
    summary: CleanupRunSummary,
    exportId: string,
    removal: ExpiredFileRemoval | null,
  ): void {
    switch (removal) {
      case null:
        summary.skipped++;
        return;
      case 'failed':
        summary.deleteFailures++;
        return;
      case 'deleted':
        summary.filesDeleted++;
        break;
      case 'missing':
        summary.filesMissing++;
        this.logger.warn(
          `Export ${exportId}: its file was already missing; marked Expired.`,
        );
        break;
    }
    summary.markedExpired++;
    this.logger.log(`Export ${exportId}: Completed -> Expired.`);
  }

  /**
   * Deletes leftover export files, reading the directory as a stream and
   * looking up their exports in batches.
   */
  private async sweepOrphanFiles(summary: CleanupRunSummary): Promise<void> {
    const modifiedBefore = new Date(
      Date.now() - this.config.orphanFileMinAgeMs,
    );
    let batch: StoredExportFile[] = [];
    for await (const file of this.files.listFiles()) {
      if (this.stopped) {
        return;
      }
      batch.push(file);
      if (batch.length >= this.config.batchSize) {
        await this.sweepBatch(batch, modifiedBefore, summary);
        batch = [];
      }
    }
    await this.sweepBatch(batch, modifiedBefore, summary);
  }

  private async sweepBatch(
    files: StoredExportFile[],
    modifiedBefore: Date,
    summary: CleanupRunSummary,
  ): Promise<void> {
    const statuses = await this.exportsRepository.findStatusesByIds([
      ...new Set(files.map((file) => file.exportId)),
    ]);
    for (const file of files) {
      if (this.stopped) {
        return;
      }
      const allowed =
        file.kind === 'temporary'
          ? ORPHAN_TEMPORARY_FILE_STATUSES
          : ORPHAN_FINAL_FILE_STATUSES;
      const status = statuses.get(file.exportId);
      if (status === undefined || !allowed.includes(status)) {
        continue;
      }
      // Checked again under the row lock: the export cannot be claimed or
      // completed while its file is deleted.
      const result = await this.exportsRepository.withExportLockedInStatus(
        file.exportId,
        allowed,
        () => this.deleteOrphan(file, modifiedBefore),
      );
      if (result === 'deleted') {
        summary.orphanFilesDeleted++;
        this.logger.log(
          `Export ${file.exportId}: deleted a leftover ${file.kind} file.`,
        );
      } else if (result === 'failed') {
        summary.orphanDeleteFailures++;
      }
    }
  }

  private async deleteOrphan(
    file: StoredExportFile,
    modifiedBefore: Date,
  ): Promise<'deleted' | 'missing' | 'recent' | 'failed'> {
    try {
      const result = await this.files.deleteIfUnmodifiedSince(
        file,
        modifiedBefore,
      );
      this.reportedPermanentFailures.delete(file.exportId);
      return result;
    } catch (error) {
      this.reportDeleteFailure(
        file.exportId,
        `a leftover ${file.kind} file`,
        error,
      );
      return 'failed';
    }
  }

  private logSummary(summary: CleanupRunSummary, durationMs: number): void {
    const message =
      `Export cleanup run finished in ${durationMs} ms: ` +
      `${summary.expiredFound} expired found, ` +
      `${summary.markedExpired} marked Expired, ` +
      `${summary.filesDeleted} files deleted, ` +
      `${summary.filesMissing} files already missing, ` +
      `${summary.deleteFailures} deletions failed, ` +
      `${summary.skipped} skipped, ` +
      `${summary.orphanFilesDeleted} leftover files deleted, ` +
      `${summary.orphanDeleteFailures} leftover deletions failed` +
      (summary.succeeded ? '.' : ' (stopped by an error).');
    const active =
      summary.expiredFound > 0 ||
      summary.orphanFilesDeleted > 0 ||
      summary.orphanDeleteFailures > 0;
    if (!summary.succeeded || summary.deleteFailures > 0) {
      this.logger.warn(message);
    } else if (active) {
      this.logger.log(message);
    } else {
      this.logger.debug(message);
    }
  }

  private scheduleNextRun(delayMs: number): void {
    if (this.stopped) {
      return;
    }
    this.timer = setTimeout(() => {
      this.timer = null;
      this.running = this.runOnce().finally(() => {
        this.running = null;
        this.scheduleNextRun(this.config.intervalMs);
      });
    }, delayMs);
  }
}
