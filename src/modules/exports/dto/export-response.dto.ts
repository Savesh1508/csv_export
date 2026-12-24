import type { ExportStatus } from '../export-status.enum.js';

/**
 * Response of `GET /exports/:id`. Only fields meant for API consumers: no
 * user id, filters, idempotency key, file key, attempts or internal
 * timestamps.
 *
 * - Counters are JSON numbers (BIGINT in PostgreSQL; a row count always
 *   fits in a safe integer), or null when not known yet.
 * - Timestamps are ISO 8601 strings in UTC, or null when not set.
 */
export interface ExportResponseDto {
  id: string;
  status: ExportStatus;
  /** Rows in the file; set when the export is Completed. */
  totalRecords: number | null;
  /** Rows written so far (0 when processing starts); null while Pending. */
  processedRecords: number | null;
  /** User-safe reason of a Failed export; null otherwise. */
  errorMessage: string | null;
  createdAt: string;
  completedAt: string | null;
  /** When the file stops being downloadable; null until set (Phase 09). */
  expiresAt: string | null;
}
