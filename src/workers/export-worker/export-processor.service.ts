import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { errorMessage } from '../../common/error-message.js';
import type {
  ExportRetryConfig,
  ExportWorkerConfig,
} from '../../config/configuration.js';
import type { CustomerFilters } from '../../modules/customers/customer-filters.js';
import { InvalidCustomerFiltersError } from '../../modules/customers/customer-filters.js';
import type { CustomerRecord } from '../../modules/customers/customers.repository.js';
import { CustomersService } from '../../modules/customers/customers.service.js';
import { ExportStatus } from '../../modules/exports/export-status.enum.js';
import {
  type ClaimedExport,
  type ExportJobState,
  ExportsRepository,
} from '../../modules/exports/exports.repository.js';
import {
  classifyExportFailure,
  ExportInterruptedError,
  ExportProcessingError,
  type FailureClassification,
} from './export-failure.classifier.js';
import { canRetryAttempt } from './export-retry.policy.js';
import { CsvFileWriter } from './csv-file-writer.js';
import { CustomerCsvTransform } from './export-csv.js';
import {
  LocalExportFiles,
  type TemporaryExportFile,
} from '../../infrastructure/storage/local-export-files.js';

/**
 * ExportProcessingError: a processing failure with a message that is safe to
 * store in `exports.error_message` and show to users. Any other error is
 * stored as {@link INTERNAL_ERROR_MESSAGE}; its details are only logged.
 */
export { ExportInterruptedError, ExportProcessingError };

export const INTERNAL_ERROR_MESSAGE =
  'The export could not be generated because of an internal error.';
export const INVALID_FILTERS_MESSAGE = 'The export filters are invalid.';
export const INTERRUPTED_MESSAGE =
  'Export processing was interrupted because the worker was shut down.';

/** Stored when the last allowed attempt failed transiently. */
export function attemptsExhaustedMessage(attempts: number): string {
  return (
    `The export could not be generated after ${attempts} attempt` +
    `${attempts === 1 ? '' : 's'} because of a temporary error.`
  );
}
const ATTEMPTS_EXHAUSTED_PATTERN =
  /^The export could not be generated after \d+ attempts? because of a temporary error\.$/;

/**
 * Dead-letter category of an export that is already Failed, derived from its
 * stored (user-safe) error message: used when the dead letter of a Failed
 * export is published again by a later delivery.
 */
export function failedExportCategory(
  errorMessage: string | null,
): 'permanent' | 'attempts-exhausted' | 'unclassified' {
  if (errorMessage !== null && ATTEMPTS_EXHAUSTED_PATTERN.test(errorMessage)) {
    return 'attempts-exhausted';
  }
  if (errorMessage === INVALID_FILTERS_MESSAGE) {
    return 'permanent';
  }
  return 'unclassified';
}

/**
 * Result of one export job, for the consumer, which settles the message
 * accordingly (see ExportJobConsumer).
 */
export type ExportJobResult =
  /** Processed by this delivery: the export is now Completed. */
  | { outcome: 'completed'; attempt: number }
  /**
   * Processed, but the export left this run's Processing state before the
   * result was recorded, so nothing was recorded.
   */
  | { outcome: 'superseded' }
  /** Not processed: the export does not exist. */
  | { outcome: 'missing' }
  /** Not processed: Processing (another delivery), Completed or Expired. */
  | { outcome: 'skipped'; status: ExportStatus }
  /** Not processed: already Failed (the consumer republishes its dead letter). */
  | {
      outcome: 'already-failed';
      attempts: number;
      errorMessage: string | null;
    }
  /** Processed by this delivery: the export is now Failed. */
  | {
      outcome: 'failed';
      attempt: number;
      category: 'permanent' | 'attempts-exhausted' | 'unclassified';
      reason: string;
    }
  /** Failed transiently: the export is Pending again, to be retried. */
  | { outcome: 'retry'; attempt: number; reason: string }
  /**
   * Not processed: the claim (or the lookup after it) failed, e.g.
   * PostgreSQL unavailable. Nothing changed; `attempts` not incremented.
   */
  | { outcome: 'claim-failed'; transient: boolean; reason: string }
  /**
   * Processed, but neither the outcome nor a retry could be recorded (e.g.
   * PostgreSQL unavailable); the export stays Processing.
   */
  | { outcome: 'unrecorded'; attempt: number; reason: string };

/**
 * Thrown when a progress update finds that the export has left this run's
 * Processing state: the run stops and records nothing.
 */
class ExportNoLongerClaimedError extends Error {
  constructor() {
    super("The export is no longer in this run's Processing state.");
    this.name = 'ExportNoLongerClaimedError';
  }
}

/** Minimum time between two `processed_records` updates of one export. */
export const PROGRESS_UPDATE_INTERVAL_MS = 1_000;

const FILTER_KEYS = new Set([
  'country',
  'firstName',
  'lastName',
  'createdAtFrom',
  'createdAtTo',
]);

/**
 * Validates the filters stored in `exports.filters` (JSONB). The API stores
 * only normalized filters, so this fails only for rows written by something
 * else; the date, country and name rules are checked by CustomersService.
 */
export function parseStoredFilters(value: unknown): CustomerFilters {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new ExportProcessingError(INVALID_FILTERS_MESSAGE, {
      reason: 'invalid-filters',
    });
  }
  const filters: Record<string, string> = {};
  for (const [key, filter] of Object.entries(value)) {
    if (!FILTER_KEYS.has(key) || typeof filter !== 'string') {
      throw new ExportProcessingError(INVALID_FILTERS_MESSAGE, {
        reason: 'invalid-filters',
      });
    }
    filters[key] = filter;
  }
  return filters;
}

function throwIfAborted(signal: AbortSignal): void {
  if (signal.aborted) {
    throw new ExportInterruptedError(INTERRUPTED_MESSAGE);
  }
}

/**
 * Processes one export job:
 *
 * 1. Claim: atomically Pending -> Processing (ExportsRepository
 *    .claimForProcessing). If that matches nothing, the export is missing,
 *    already being processed, or final (Completed / Failed / Expired), and
 *    the job is skipped without changing anything. This makes duplicate and
 *    concurrent deliveries harmless, across all worker instances.
 * 2. Stream the matching customers into a temporary CSV file (Phase 07):
 *
 *        PostgreSQL --keyset pages--> Readable (customer batches)
 *          --> CustomerCsvTransform (csv-stringify) --> CsvFileWriter (file)
 *
 *    joined with stream.pipeline, so backpressure flows from the file back
 *    to the database reads, and an error or abort anywhere destroys every
 *    stream and stops further queries. Memory is bounded by a few batches,
 *    whatever the export size. `processed_records` is updated as rows are
 *    written (at most every PROGRESS_UPDATE_INTERVAL_MS).
 * 3. Rename the complete file to its key.
 * 4. Processing -> Completed with `file_key`, `total_records` and
 *    `processed_records` (both the number of rows in the file),
 *    `completed_at`.
 *
 * Failures (Phase 11) are classified (classifyExportFailure):
 * - transient and `attempt < EXPORT_MAX_ATTEMPTS`: Processing -> Pending
 *   (markRetryPending, fenced like the final updates); the consumer then
 *   publishes a delayed retry message. The next claim increments attempts.
 * - transient on the last attempt: Processing -> Failed ("after N
 *   attempts"); permanent or unclassified: Processing -> Failed with the
 *   user-safe message. The consumer publishes a dead letter.
 * The temporary or final file is deleted once the new state is recorded.
 * All these updates apply only to this run's claim, so they never overwrite
 * another state. If the new state cannot be recorded (e.g. PostgreSQL
 * unavailable), the result is `unrecorded` and the export stays Processing.
 *
 * A claim that throws (PostgreSQL unavailable) changes nothing, attempts
 * included: `claim-failed`. A job that cannot be claimed is classified from
 * the export's current state (missing, Failed, or another state).
 *
 * Resolves only after the outcome has been committed to PostgreSQL, so the
 * caller acknowledges the message after the database update.
 */
@Injectable()
export class ExportProcessor {
  private readonly logger = new Logger(ExportProcessor.name);
  private readonly batchSize: number;
  private readonly retryConfig: ExportRetryConfig;

  constructor(
    private readonly exportsRepository: ExportsRepository,
    private readonly customersService: CustomersService,
    private readonly files: LocalExportFiles,
    configService: ConfigService,
  ) {
    this.batchSize =
      configService.getOrThrow<ExportWorkerConfig>('exportWorker').batchSize;
    this.retryConfig =
      configService.getOrThrow<ExportRetryConfig>('exportRetry');
  }

  /** Processes one job and reports what happened in detail. Never throws. */
  async run(exportId: string, signal: AbortSignal): Promise<ExportJobResult> {
    let claimed: ClaimedExport | null;
    try {
      claimed = await this.exportsRepository.claimForProcessing(exportId);
    } catch (error) {
      return this.claimFailed(exportId, 'claim', error);
    }
    if (claimed === null) {
      return this.skip(exportId);
    }
    this.logger.log(
      `Export ${exportId}: Pending -> Processing (attempt ${claimed.attempt}).`,
    );

    let fileKey: string | null = null;
    try {
      const filters = parseStoredFilters(claimed.filters);
      throwIfAborted(signal);
      const batches = this.openBatches(filters);
      const file = await this.writeCsvFile(claimed, batches, signal);
      fileKey = file.fileKey;
      const records = file.records;
      // No abort check from here on: the file is complete, and recording it
      // is one short UPDATE. Discarding it on shutdown would waste the run.
      const completed = await this.exportsRepository.markCompleted(claimed, {
        fileKey,
        totalRecords: records,
      });
      if (!completed) {
        // Not this run's export any more: its file must not be published.
        await this.removeFile(exportId, fileKey);
        return this.superseded(exportId, ExportStatus.Completed);
      }
      this.logger.log(
        `Export ${exportId}: Processing -> Completed (${records} records, file ${fileKey}).`,
      );
      return { outcome: 'completed', attempt: claimed.attempt };
    } catch (error) {
      return this.fail(claimed, fileKey, error);
    }
  }

  /**
   * Keyset batches of the matching customers; nothing is read until the
   * pipeline consumes them. Invalid filters fail here, before any query.
   */
  private openBatches(
    filters: CustomerFilters,
  ): AsyncGenerator<CustomerRecord[], void, undefined> {
    try {
      return this.customersService.readBatchesByFilters(
        filters,
        this.batchSize,
      );
    } catch (error) {
      if (error instanceof InvalidCustomerFiltersError) {
        throw new ExportProcessingError(INVALID_FILTERS_MESSAGE, {
          cause: error,
          reason: 'invalid-filters',
        });
      }
      throw error;
    }
  }

  /**
   * Streams the batches into a temporary CSV file and publishes it under the
   * export's key. On any failure (including an abort) the pipeline's streams
   * are destroyed, no further batch is read, the temporary file is deleted,
   * and the error is rethrown (an abort as INTERRUPTED_MESSAGE).
   */
  private async writeCsvFile(
    claimed: ClaimedExport,
    batches: AsyncGenerator<CustomerRecord[], void, undefined>,
    signal: AbortSignal,
  ): Promise<{ fileKey: string; records: number }> {
    let temporary: TemporaryExportFile | null = null;
    try {
      temporary = await this.files.createTemporary(claimed.id);
      const transform = new CustomerCsvTransform();
      const writer = new CsvFileWriter(
        temporary.handle,
        this.progressReporter(claimed),
      );
      await pipeline(
        // highWaterMark 1: the reader fetches at most one batch ahead.
        Readable.from(batches, { objectMode: true, highWaterMark: 1 }),
        transform,
        writer,
        { signal },
      );
      if (writer.recordsWritten !== transform.recordsEncoded) {
        throw new Error(
          `Wrote ${writer.recordsWritten} of ${transform.recordsEncoded} encoded records.`,
        );
      }
      const fileKey = await this.files.publish(temporary);
      temporary = null;
      return { fileKey, records: writer.recordsWritten };
    } catch (error) {
      // The generator may not have been started (e.g. createTemporary
      // failed); return() ends it either way, so no query runs later.
      await batches.return(undefined).catch(() => undefined);
      if (temporary !== null) {
        await this.discardTemporary(claimed.id, temporary);
      }
      if (signal.aborted && !(error instanceof ExportProcessingError)) {
        throw new ExportInterruptedError(INTERRUPTED_MESSAGE, { cause: error });
      }
      throw error;
    }
  }

  /**
   * Called by the file writer after each written batch: stores the number of
   * written rows in `processed_records`, at most every
   * PROGRESS_UPDATE_INTERVAL_MS (the final count is stored on completion).
   * Stops the run if the export is no longer claimed by it.
   */
  private progressReporter(
    claimed: ClaimedExport,
  ): (recordsWritten: number) => Promise<void> {
    let lastUpdate = Date.now();
    return async (recordsWritten) => {
      const now = Date.now();
      if (now - lastUpdate < PROGRESS_UPDATE_INTERVAL_MS) {
        return;
      }
      lastUpdate = now;
      const updated = await this.exportsRepository.updateProgress(
        claimed,
        recordsWritten,
      );
      if (!updated) {
        throw new ExportNoLongerClaimedError();
      }
    };
  }

  /** Best effort: a leftover temporary file is logged, not a failure. */
  private async discardTemporary(
    exportId: string,
    file: TemporaryExportFile,
  ): Promise<void> {
    try {
      await this.files.discard(file);
    } catch (error) {
      this.logger.warn(
        `Export ${exportId}: could not delete temporary file of ${file.fileKey}: ${errorMessage(error)}`,
      );
    }
  }

  private async fail(
    claimed: ClaimedExport,
    fileKey: string | null,
    error: unknown,
  ): Promise<ExportJobResult> {
    const classification = classifyExportFailure(error);
    const known =
      error instanceof ExportProcessingError &&
      !(error instanceof ExportInterruptedError);
    const cause =
      error instanceof ExportProcessingError && error.cause !== undefined
        ? error.cause
        : error;
    // Stack traces go to the worker log only, never to error_message.
    const stack =
      cause instanceof Error && !(cause instanceof ExportProcessingError)
        ? cause.stack
        : undefined;
    this.logger.error(
      `Export ${claimed.id}: processing failed (attempt ${claimed.attempt}, ` +
        `${classification.category}: ${classification.reason}): ${errorMessage(cause)}`,
      stack,
    );

    if (
      classification.category === 'transient' &&
      canRetryAttempt(claimed.attempt, this.retryConfig)
    ) {
      return this.scheduleRetry(claimed, fileKey, classification);
    }

    const category =
      classification.category === 'transient'
        ? 'attempts-exhausted'
        : classification.category;
    const publicMessage =
      category === 'attempts-exhausted'
        ? attemptsExhaustedMessage(claimed.attempt)
        : known
          ? error.message
          : INTERNAL_ERROR_MESSAGE;

    let failed: boolean;
    try {
      failed = await this.exportsRepository.markFailed(claimed, publicMessage);
    } catch (recordError) {
      return this.unrecorded(claimed, classification, recordError);
    }
    if (!failed) {
      // E.g. the Completed update committed but its result was lost: keep
      // the file, it may belong to the Completed export.
      return this.superseded(claimed.id, ExportStatus.Failed);
    }
    if (fileKey !== null) {
      await this.removeFile(claimed.id, fileKey);
    }
    this.logger.warn(
      `Export ${claimed.id}: Processing -> Failed after attempt ` +
        `${claimed.attempt} (${category}: ${classification.reason}; ` +
        `"${publicMessage}").`,
    );
    return {
      outcome: 'failed',
      attempt: claimed.attempt,
      category,
      reason: classification.reason,
    };
  }

  /** Transient failure with attempts left: Processing -> Pending. */
  private async scheduleRetry(
    claimed: ClaimedExport,
    fileKey: string | null,
    classification: FailureClassification,
  ): Promise<ExportJobResult> {
    let moved: boolean;
    try {
      moved = await this.exportsRepository.markRetryPending(claimed);
    } catch (recordError) {
      return this.unrecorded(claimed, classification, recordError);
    }
    if (!moved) {
      return this.superseded(claimed.id, ExportStatus.Pending);
    }
    if (fileKey !== null) {
      await this.removeFile(claimed.id, fileKey);
    }
    this.logger.warn(
      `Export ${claimed.id}: Processing -> Pending after attempt ` +
        `${claimed.attempt} of ${this.retryConfig.maxAttempts} ` +
        `(${classification.reason}); a retry will be scheduled.`,
    );
    return {
      outcome: 'retry',
      attempt: claimed.attempt,
      reason: classification.reason,
    };
  }

  private unrecorded(
    claimed: ClaimedExport,
    classification: FailureClassification,
    recordError: unknown,
  ): ExportJobResult {
    // The export stays Processing (stuck-export recovery: Phase 12).
    this.logger.error(
      `Export ${claimed.id}: the outcome of attempt ${claimed.attempt} could ` +
        `not be recorded (${classifyExportFailure(recordError).reason}): ` +
        `${errorMessage(recordError)}. The export stays Processing.`,
    );
    return {
      outcome: 'unrecorded',
      attempt: claimed.attempt,
      reason: classification.reason,
    };
  }

  private claimFailed(
    exportId: string,
    step: 'claim' | 'status lookup',
    error: unknown,
  ): ExportJobResult {
    const { category, reason } = classifyExportFailure(error);
    this.logger.error(
      `Export ${exportId}: ${step} failed (${category}: ${reason}): ` +
        `${errorMessage(error)}. Nothing was changed.`,
    );
    return {
      outcome: 'claim-failed',
      transient: category === 'transient',
      reason,
    };
  }

  /** Classifies an export that could not be claimed. */
  private async skip(exportId: string): Promise<ExportJobResult> {
    let state: ExportJobState | null;
    try {
      state = await this.exportsRepository.findJobStateById(exportId);
    } catch (error) {
      return this.claimFailed(exportId, 'status lookup', error);
    }
    if (state === null) {
      this.logger.warn(`Export ${exportId} does not exist; job skipped.`);
      return { outcome: 'missing' };
    }
    if (state.status === ExportStatus.Failed) {
      this.logger.log(
        `Export ${exportId} is already Failed (attempts ${state.attempts}); ` +
          'its dead letter will be published again.',
      );
      return {
        outcome: 'already-failed',
        attempts: state.attempts,
        errorMessage: state.errorMessage,
      };
    }
    if (state.status === ExportStatus.Processing) {
      this.logger.warn(
        `Export ${exportId} is already Processing (duplicate delivery, or ` +
          'an interrupted earlier run); job skipped.',
      );
    } else {
      this.logger.log(
        `Export ${exportId} is already ${state.status}; job skipped.`,
      );
    }
    return { outcome: 'skipped', status: state.status };
  }

  private async superseded(
    exportId: string,
    attempted: ExportStatus,
  ): Promise<ExportJobResult> {
    const state = await this.exportsRepository
      .findJobStateById(exportId)
      .catch(() => null);
    this.logger.warn(
      `Export ${exportId}: not marked ${attempted}, it is no longer in this ` +
        `run's Processing state (now ${state?.status ?? 'unknown'}).`,
    );
    return { outcome: 'superseded' };
  }

  /** Best effort: a leftover file is logged, not treated as a failure. */
  private async removeFile(exportId: string, fileKey: string): Promise<void> {
    try {
      await this.files.delete(fileKey);
    } catch (error) {
      this.logger.warn(
        `Export ${exportId}: could not delete file ${fileKey}: ${errorMessage(error)}`,
      );
    }
  }
}
