import { Injectable } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import type { Repository } from 'typeorm';
import { Export } from './entities/export.entity.js';
import { ExportStatus } from './export-status.enum.js';
import type { NormalizedExportFilters } from './export-filters.js';

export interface NewExport {
  userId: string;
  filters: NormalizedExportFilters;
  filtersHash: string;
  idempotencyKey: string | null;
}

/** The columns export creation needs back from the database. */
export interface ExportCreationRow {
  id: string;
  status: ExportStatus;
  filtersHash: string;
  /** When the job was published to RabbitMQ; null if not (yet). */
  dispatchedAt: Date | null;
}

export type InsertExportResult =
  | { created: true; row: ExportCreationRow }
  | { created: false; row: ExportCreationRow | null };

interface RawExportCreationRow {
  id: string;
  status: ExportStatus;
  filters_hash: string;
  dispatched_at: Date | null;
}

function toCreationRow(raw: RawExportCreationRow): ExportCreationRow {
  return {
    id: raw.id,
    status: raw.status,
    filtersHash: raw.filters_hash,
    dispatchedAt: raw.dispatched_at,
  };
}

/** What the API shows about an export (GET /exports/:id and download). */
export interface ExportDetails {
  id: string;
  status: ExportStatus;
  /** Key of the generated file (Completed exports); never a path. */
  fileKey: string | null;
  /** BIGINT, as the decimal string returned by the pg driver. */
  totalRecords: string | null;
  /** BIGINT, as the decimal string returned by the pg driver. */
  processedRecords: string | null;
  /** User-safe message of a Failed export. */
  errorMessage: string | null;
  createdAt: Date;
  completedAt: Date | null;
  expiresAt: Date | null;
  /**
   * `expires_at > now()`, evaluated by PostgreSQL (the same clock as the
   * cleanup task): false when expires_at is NULL or has passed.
   */
  withinRetention: boolean;
}

interface RawExportDetails {
  id: string;
  status: ExportStatus;
  file_key: string | null;
  total_records: string | null;
  processed_records: string | null;
  error_message: string | null;
  created_at: Date;
  completed_at: Date | null;
  expires_at: Date | null;
  within_retention: boolean;
}

/** An export the worker has claimed (moved from Pending to Processing). */
export interface ClaimedExport {
  id: string;
  /** Stored filters (JSONB), exactly as read; validated by the worker. */
  filters: unknown;
  /**
   * `attempts` after the claim. Later updates of this processing run require
   * it to be unchanged, so they never overwrite a state set by anyone else.
   */
  attempt: number;
}

interface RawClaimedExport {
  id: string;
  filters: unknown;
  attempts: number;
}

/** What the worker needs to know about an export it could not claim. */
export interface ExportJobState {
  status: ExportStatus;
  attempts: number;
  errorMessage: string | null;
}

/**
 * TypeORM returns `[rows, affectedCount]` for UPDATE statements run through
 * `query()` (other statements return the rows only).
 */
type UpdateQueryResult<T> = [T[], number];

/**
 * How long a Completed export stays downloadable, counted from the commit of
 * Completed. A SQL literal (not a parameter): both the completion and the
 * backfill migration use exactly this interval.
 */
export const EXPORT_RETENTION_SQL = `interval '24 hours'`;

/**
 * Exact text form of a timestamptz (UTC, microseconds) for keyset cursors:
 * a JS Date would drop the microseconds of `now() + interval`.
 */
const EXPIRES_AT_CURSOR_SQL = `to_char("expires_at" AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24":"MI":"SS.US"Z"')`;

/**
 * If storage stalls while a cleanup transaction (expiration or leftover-file
 * sweep) holds a row lock, PostgreSQL ends the session after this long,
 * releasing the lock.
 */
const LOCK_IDLE_TIMEOUT = '60s';

/** A Completed export past its `expires_at`, found by the cleanup scan. */
export interface ExpiredExportCandidate {
  id: string;
  /** Keyset position: exact `expires_at` text and id. */
  cursor: ExpiredExportCursor;
}

export interface ExpiredExportCursor {
  expiresAt: string;
  id: string;
}

/**
 * What happened to an export's file during expiration: removed now, already
 * gone (or no file key), or could not be removed (the export is left
 * Completed and retried by a later run).
 */
export type ExpiredFileRemoval = 'deleted' | 'missing' | 'failed';

export interface DispatchLockOptions {
  /**
   * false: wait for another transaction that holds the row (HTTP requests).
   * true: skip the export if it is locked (background retries).
   */
  skipLocked: boolean;
}

/**
 * Data access for exports, used by the API and the Export Worker. All values
 * are bound as query parameters. Every status change is a conditional UPDATE
 * on the expected current status, so an invalid transition changes nothing.
 */
@Injectable()
export class ExportsRepository {
  constructor(
    @InjectRepository(Export)
    private readonly repository: Repository<Export>,
  ) {}

  /**
   * Inserts an export unless the user already has one with the same
   * idempotency key, in a single statement.
   *
   * `ON CONFLICT ... DO NOTHING` uses the UQ_exports_user_id_idempotency_key
   * unique index as the arbiter, so the database decides which of several
   * concurrent requests wins: a losing insert waits for the winning
   * transaction and then does nothing, without raising a unique violation.
   * In that case the existing export is read back. NULL keys never conflict.
   *
   * `row` is null only if the conflicting export disappeared between the two
   * statements (it was deleted); the caller may retry.
   */
  async insertOrFindByIdempotencyKey(
    data: NewExport,
  ): Promise<InsertExportResult> {
    const inserted: RawExportCreationRow[] = await this.repository.query(
      `INSERT INTO "exports" ("user_id", "filters", "filters_hash", "idempotency_key")
       VALUES ($1, $2::jsonb, $3, $4)
       ON CONFLICT ("user_id", "idempotency_key") DO NOTHING
       RETURNING "id", "status", "filters_hash", "dispatched_at"`,
      [
        data.userId,
        JSON.stringify(data.filters),
        data.filtersHash,
        data.idempotencyKey,
      ],
    );
    if (inserted.length > 0) {
      return { created: true, row: toCreationRow(inserted[0]) };
    }

    // Only a non-null key can conflict. A separate statement sees the
    // committed winner under READ COMMITTED.
    const existing: RawExportCreationRow[] = await this.repository.query(
      `SELECT "id", "status", "filters_hash", "dispatched_at"
         FROM "exports"
        WHERE "user_id" = $1 AND "idempotency_key" = $2`,
      [data.userId, data.idempotencyKey],
    );
    return {
      created: false,
      row: existing.length > 0 ? toCreationRow(existing[0]) : null,
    };
  }

  /**
   * Publishes an export's job at most once: locks the export row if it is
   * Pending and not dispatched yet, runs `publish` while holding the lock,
   * and sets `dispatched_at` in the same transaction.
   *
   * - Returns false when there is nothing to do: the export was already
   *   dispatched (possibly by a concurrent request that held the lock first),
   *   is no longer Pending, does not exist, or (with `skipLocked`) is locked.
   * - If `publish` throws, the transaction rolls back and `dispatched_at`
   *   stays NULL, so the export can be dispatched again later.
   *
   * Concurrent callers are serialized by the row lock; after waiting, a
   * caller re-checks `dispatched_at` (READ COMMITTED re-evaluates the WHERE
   * clause on the updated row) and does not publish a second time.
   */
  async dispatchOnce(
    exportId: string,
    options: DispatchLockOptions,
    publish: () => Promise<void>,
  ): Promise<boolean> {
    const lockClause = options.skipLocked
      ? 'FOR UPDATE SKIP LOCKED'
      : 'FOR UPDATE';
    return this.repository.manager.transaction(async (manager) => {
      const locked: { id: string }[] = await manager.query(
        `SELECT "id"
           FROM "exports"
          WHERE "id" = $1 AND "status" = $2 AND "dispatched_at" IS NULL
          ${lockClause}`,
        [exportId, ExportStatus.Pending],
      );
      if (locked.length === 0) {
        return false;
      }

      await publish();

      await manager.query(
        `UPDATE "exports"
            SET "dispatched_at" = now(), "updated_at" = now()
          WHERE "id" = $1`,
        [exportId],
      );
      return true;
    });
  }

  /**
   * Export Worker: atomically moves a Pending export to Processing and
   * returns it; returns null if the export does not exist or is not Pending.
   *
   * This single conditional UPDATE is what prevents duplicate processing:
   * concurrent deliveries of the same job (in this or any other worker
   * instance) are serialized by the row lock, and every one after the first
   * re-evaluates `status = 'Pending'` on the updated row, matches nothing and
   * gets null. Completed, Failed, Expired and Processing exports are never
   * claimed. It also waits for an API transaction that is still dispatching
   * the export (dispatchOnce holds the same row lock).
   *
   * Sets `started_at`, increments `attempts`, clears `error_message` and
   * `total_records`, and starts `processed_records` at 0.
   */
  async claimForProcessing(exportId: string): Promise<ClaimedExport | null> {
    const [rows]: UpdateQueryResult<RawClaimedExport> =
      await this.repository.query(
        `UPDATE "exports"
            SET "status" = $2,
                "started_at" = now(),
                "attempts" = "attempts" + 1,
                "error_message" = NULL,
                "total_records" = NULL,
                "processed_records" = 0,
                "updated_at" = now()
          WHERE "id" = $1 AND "status" = $3
          RETURNING "id", "filters", "attempts"`,
        [exportId, ExportStatus.Processing, ExportStatus.Pending],
      );
    if (rows.length === 0) {
      return null;
    }
    return {
      id: rows[0].id,
      filters: rows[0].filters,
      attempt: rows[0].attempts,
    };
  }

  /**
   * The export if it exists AND belongs to the user; null otherwise. Owner
   * and id are checked in the same statement, so "someone else's export"
   * and "no such export" are indistinguishable to the caller.
   */
  async findForUser(
    exportId: string,
    userId: string,
  ): Promise<ExportDetails | null> {
    const rows: RawExportDetails[] = await this.repository.query(
      `SELECT "id", "status", "file_key", "total_records", "processed_records",
              "error_message", "created_at", "completed_at", "expires_at",
              COALESCE("expires_at" > now(), false) AS "within_retention"
         FROM "exports"
        WHERE "id" = $1 AND "user_id" = $2`,
      [exportId, userId],
    );
    if (rows.length === 0) {
      return null;
    }
    const row = rows[0];
    return {
      id: row.id,
      status: row.status,
      fileKey: row.file_key,
      totalRecords: row.total_records,
      processedRecords: row.processed_records,
      errorMessage: row.error_message,
      createdAt: row.created_at,
      completedAt: row.completed_at,
      expiresAt: row.expires_at,
      withinRetention: row.within_retention,
    };
  }

  /**
   * Export Worker: records progress (customer rows written to the file so
   * far) of the processing run that claimed the export. Returns false,
   * changing nothing, if the export is no longer in that run's Processing
   * state, in which case the run should stop.
   *
   * Counts are passed as decimal strings: BIGINT columns, no precision loss.
   */
  async updateProgress(
    claimed: ClaimedExport,
    processedRecords: number,
  ): Promise<boolean> {
    const [, affected]: UpdateQueryResult<unknown> =
      await this.repository.query(
        `UPDATE "exports"
          SET "processed_records" = $3::bigint,
              "updated_at" = now()
        WHERE "id" = $1 AND "attempts" = $2 AND "status" = $4`,
        [
          claimed.id,
          claimed.attempt,
          String(processedRecords),
          ExportStatus.Processing,
        ],
      );
    return affected === 1;
  }

  /**
   * Export Worker: Processing -> Completed for the processing run that
   * claimed the export (`attempt`), with the number of customer rows in the
   * file as both `total_records` and `processed_records`. Returns false,
   * changing nothing, if the export is no longer in that run's Processing
   * state.
   *
   * `completed_at = now()` and `expires_at = now() + 24 hours` come from the
   * same PostgreSQL transaction timestamp, so they differ by exactly the
   * retention period, counted from this commit. Only this update sets
   * `expires_at`: it matches only a Processing export, so a repeated or late
   * completion can never extend an expiration, and Failed exports never get
   * one.
   */
  async markCompleted(
    claimed: ClaimedExport,
    result: { fileKey: string; totalRecords: number },
  ): Promise<boolean> {
    const [, affected]: UpdateQueryResult<unknown> =
      await this.repository.query(
        `UPDATE "exports"
          SET "status" = $3,
              "file_key" = $4,
              "total_records" = $5::bigint,
              "processed_records" = $5::bigint,
              "error_message" = NULL,
              "completed_at" = now(),
              "expires_at" = now() + ${EXPORT_RETENTION_SQL},
              "updated_at" = now()
        WHERE "id" = $1 AND "attempts" = $2 AND "status" = $6`,
        [
          claimed.id,
          claimed.attempt,
          ExportStatus.Completed,
          result.fileKey,
          String(result.totalRecords),
          ExportStatus.Processing,
        ],
      );
    return affected === 1;
  }

  /**
   * Export Worker: Processing -> Failed for the processing run that claimed
   * the export, with a message that is safe to show to users. Returns false,
   * changing nothing, if the export is no longer in that run's Processing
   * state (for example, it was already Completed).
   */
  async markFailed(
    claimed: ClaimedExport,
    errorMessage: string,
  ): Promise<boolean> {
    const [, affected]: UpdateQueryResult<unknown> =
      await this.repository.query(
        `UPDATE "exports"
          SET "status" = $3,
              "error_message" = $4,
              "updated_at" = now()
        WHERE "id" = $1 AND "attempts" = $2 AND "status" = $5`,
        [
          claimed.id,
          claimed.attempt,
          ExportStatus.Failed,
          errorMessage,
          ExportStatus.Processing,
        ],
      );
    return affected === 1;
  }

  /**
   * Export Worker: Processing -> Pending for the processing run
   * that claimed the export (`attempt`), after a transient failure, so that a
   * later delivery (the delayed retry message) can claim it again with the
   * unchanged claim, which increments `attempts`. Returns false, changing
   * nothing, if the export is no longer in that run's Processing state.
   *
   * `attempts` is not changed (it counts claims), `dispatched_at` stays set
   * (the API's dispatch retry task never republishes it), `started_at` keeps
   * the start of the last attempt, and the counters and error message are
   * cleared as for a new export.
   */
  async markRetryPending(claimed: ClaimedExport): Promise<boolean> {
    const [, affected]: UpdateQueryResult<unknown> =
      await this.repository.query(
        `UPDATE "exports"
          SET "status" = $3,
              "error_message" = NULL,
              "total_records" = NULL,
              "processed_records" = NULL,
              "updated_at" = now()
        WHERE "id" = $1 AND "attempts" = $2 AND "status" = $4`,
        [
          claimed.id,
          claimed.attempt,
          ExportStatus.Pending,
          ExportStatus.Processing,
        ],
      );
    return affected === 1;
  }

  /**
   * Status, attempts and stored error message of an export, or null if it
   * does not exist. Used by the worker for a job it could not claim (e.g. to
   * publish the dead letter of an already Failed export).
   */
  async findJobStateById(exportId: string): Promise<ExportJobState | null> {
    const rows: {
      status: ExportStatus;
      attempts: number;
      error_message: string | null;
    }[] = await this.repository.query(
      `SELECT "status", "attempts", "error_message" FROM "exports" WHERE "id" = $1`,
      [exportId],
    );
    if (rows.length === 0) {
      return null;
    }
    return {
      status: rows[0].status,
      attempts: rows[0].attempts,
      errorMessage: rows[0].error_message,
    };
  }

  /**
   * Pending exports whose job has not been published, oldest first. Only
   * exports older than `minAgeMs` are returned, to leave fresh ones to the
   * request that created them.
   */
  async findUndispatchedPendingIds(
    minAgeMs: number,
    limit: number,
  ): Promise<string[]> {
    const rows: { id: string }[] = await this.repository.query(
      `SELECT "id"
         FROM "exports"
        WHERE "status" = $1
          AND "dispatched_at" IS NULL
          AND "created_at" < now() - $2 * interval '1 millisecond'
        ORDER BY "created_at"
        LIMIT $3`,
      [ExportStatus.Pending, minAgeMs, limit],
    );
    return rows.map((row) => row.id);
  }

  /**
   * Cleanup: Completed exports whose `expires_at` has passed, in
   * (expires_at, id) order after `after`, at most `limit`. Reads ids only and
   * locks nothing (IDX_exports_completed_expires_at_id). Each one is then
   * expired with {@link expireOnce}, which checks again under a row lock.
   */
  async findExpiredCompleted(
    after: ExpiredExportCursor | null,
    limit: number,
  ): Promise<ExpiredExportCandidate[]> {
    const keyset =
      after === null
        ? ''
        : `AND ("expires_at", "id") > (CAST($3 AS timestamptz), CAST($4 AS uuid))`;
    const parameters: unknown[] = [ExportStatus.Completed, limit];
    if (after !== null) {
      parameters.push(after.expiresAt, after.id);
    }
    const rows: { id: string; cursor_expires_at: string }[] =
      await this.repository.query(
        `SELECT "id", ${EXPIRES_AT_CURSOR_SQL} AS "cursor_expires_at"
           FROM "exports"
          WHERE "status" = $1 AND "expires_at" <= now() ${keyset}
          ORDER BY "expires_at", "id"
          LIMIT $2`,
        parameters,
      );
    return rows.map((row) => ({
      id: row.id,
      cursor: { expiresAt: row.cursor_expires_at, id: row.id },
    }));
  }

  /**
   * Cleanup: Completed -> Expired for one export whose `expires_at` has
   * passed, after its file is removed. In one short transaction:
   *
   * 1. Lock the row if it is still Completed and expired
   *    (`FOR UPDATE SKIP LOCKED`). Returns null, doing nothing, if it is not
   *    (already Expired, not expired) or another cleanup holds it: two
   *    cleanup processes never handle the same export at the same time.
   * 2. `removeFile(file_key)`: deleting one file, the only file-system work
   *    done while the lock is held.
   * 3. If the file is deleted or already missing, set Expired. If removal
   *    failed, nothing changes: the export stays Completed (downloads are
   *    refused anyway, by expires_at) and a later run retries.
   *
   * Crash safety: if the process stops after the file is deleted but before
   * the commit, the transaction rolls back (lock released, still Completed),
   * and the next run finds the file missing and sets Expired.
   */
  async expireOnce(
    exportId: string,
    removeFile: (fileKey: string | null) => Promise<ExpiredFileRemoval>,
  ): Promise<ExpiredFileRemoval | null> {
    return this.repository.manager.transaction(async (manager) => {
      await manager.query(
        `SET LOCAL idle_in_transaction_session_timeout = '${LOCK_IDLE_TIMEOUT}'`,
      );
      const locked: { file_key: string | null }[] = await manager.query(
        `SELECT "file_key"
           FROM "exports"
          WHERE "id" = $1 AND "status" = $2 AND "expires_at" <= now()
          FOR UPDATE SKIP LOCKED`,
        [exportId, ExportStatus.Completed],
      );
      if (locked.length === 0) {
        return null;
      }

      const removal = await removeFile(locked[0].file_key);
      if (removal === 'failed') {
        return removal;
      }

      await manager.query(
        `UPDATE "exports"
            SET "status" = $2, "updated_at" = now()
          WHERE "id" = $1 AND "status" = $3`,
        [exportId, ExportStatus.Expired, ExportStatus.Completed],
      );
      return removal;
    });
  }

  /** Statuses of the given exports; ids that do not exist are absent. */
  async findStatusesByIds(
    exportIds: readonly string[],
  ): Promise<Map<string, ExportStatus>> {
    if (exportIds.length === 0) {
      return new Map();
    }
    const rows: { id: string; status: ExportStatus }[] =
      await this.repository.query(
        `SELECT "id", "status" FROM "exports" WHERE "id" = ANY($1::uuid[])`,
        [exportIds],
      );
    return new Map(rows.map((row) => [row.id, row.status]));
  }

  /**
   * Cleanup of leftover files: runs `action` while holding the export's row
   * lock, if the export exists and is in one of `statuses`; returns null
   * (without running it) otherwise or if the row is locked. Holding the lock
   * means the worker cannot claim or complete the export meanwhile.
   */
  async withExportLockedInStatus<T>(
    exportId: string,
    statuses: readonly ExportStatus[],
    action: () => Promise<T>,
  ): Promise<T | null> {
    return this.repository.manager.transaction(async (manager) => {
      await manager.query(
        `SET LOCAL idle_in_transaction_session_timeout = '${LOCK_IDLE_TIMEOUT}'`,
      );
      const locked: unknown[] = await manager.query(
        `SELECT 1
           FROM "exports"
          WHERE "id" = $1 AND "status" = ANY($2::export_status_enum[])
          FOR UPDATE SKIP LOCKED`,
        [exportId, statuses],
      );
      return locked.length === 0 ? null : action();
    });
  }
}
