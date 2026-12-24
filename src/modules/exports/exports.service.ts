import {
  BadRequestException,
  ConflictException,
  GoneException,
  Inject,
  Injectable,
  InternalServerErrorException,
  Logger,
  NotFoundException,
  ServiceUnavailableException,
} from '@nestjs/common';
import {
  EXPORT_STORAGE,
  type ExportFileDownload,
  type ExportStorage,
} from '../../infrastructure/storage/export-storage.js';
import { InvalidCustomerFiltersError } from '../customers/customer-filters.js';
import type { CreateExportDto } from './dto/create-export.dto.js';
import type { ExportCreatedResponseDto } from './dto/export-created-response.dto.js';
import type { ExportResponseDto } from './dto/export-response.dto.js';
import {
  computeFiltersHash,
  normalizeExportFilters,
  type NormalizedExportFilters,
} from './export-filters.js';
import { ExportStatus } from './export-status.enum.js';
import { type ExportDetails, ExportsRepository } from './exports.repository.js';
import {
  ExportDispatchError,
  ExportDispatchService,
} from './messaging/export-dispatch.service.js';

/** Attempts when a conflicting export vanishes between insert and read. */
const MAX_CREATE_ATTEMPTS = 3;

/** Same answer for a missing export and another user's export. */
const NOT_FOUND_MESSAGE = 'Export not found.';
const FILE_UNAVAILABLE_MESSAGE = 'The export file is no longer available.';

/** A completed export's file, ready to be streamed to the client. */
export interface ExportDownload {
  file: ExportFileDownload;
  /** Safe download name (`export-<uuid>.csv`). */
  filename: string;
}

/** BIGINT counter (decimal string from pg) as a JSON number. */
function toCount(value: string | null): number | null {
  if (value === null) {
    return null;
  }
  const count = Number(value);
  // A row count cannot exceed 2^53 - 1; anything else is corrupt data.
  if (!Number.isSafeInteger(count) || count < 0) {
    throw new Error(`Invalid record counter "${value}".`);
  }
  return count;
}

function toResponse(details: ExportDetails): ExportResponseDto {
  return {
    id: details.id,
    status: details.status,
    totalRecords: toCount(details.totalRecords),
    processedRecords: toCount(details.processedRecords),
    errorMessage:
      details.status === ExportStatus.Failed ? details.errorMessage : null,
    createdAt: details.createdAt.toISOString(),
    completedAt: details.completedAt?.toISOString() ?? null,
    expiresAt: details.expiresAt?.toISOString() ?? null,
  };
}

@Injectable()
export class ExportsService {
  private readonly logger = new Logger(ExportsService.name);

  constructor(
    private readonly exportsRepository: ExportsRepository,
    private readonly dispatchService: ExportDispatchService,
    @Inject(EXPORT_STORAGE) private readonly files: ExportStorage,
  ) {}

  /**
   * The user's export as stored (read only; no state changes). 404 if it
   * does not exist or belongs to another user: the two cases are not
   * distinguished. One primary-key lookup that checks the id and the owner
   * in the same statement; always the current state in PostgreSQL.
   */
  async getExport(
    userId: string,
    exportId: string,
  ): Promise<ExportResponseDto> {
    return toResponse(await this.findOwnExport(userId, exportId));
  }

  /**
   * Opens the user's completed export file for downloading. Every check is
   * made, and the file opened, before anything is sent, so each failure is
   * a normal error response (read only; no state changes):
   *
   * - 404: no such export for this user (also another user's export).
   * - 409: Pending, Processing or Failed (no file to download).
   * - 410: Expired, Completed but past `expires_at`, or Completed but the
   *   file is gone.
   *
   * Expiration is enforced here, not only by the cleanup task: a Completed
   * export is served only while `expires_at > now()` as evaluated by
   * PostgreSQL (the clock the cleanup also uses), so it is refused from the
   * moment it expires even if cleanup has not run yet.
   */
  async openDownload(
    userId: string,
    exportId: string,
  ): Promise<ExportDownload> {
    const details = await this.findOwnExport(userId, exportId);
    switch (details.status) {
      case ExportStatus.Pending:
      case ExportStatus.Processing:
        throw new ConflictException(
          `The export is not ready for download yet (status: ${details.status}).`,
        );
      case ExportStatus.Failed:
        throw new ConflictException(
          'The export failed and has no file to download.',
        );
      case ExportStatus.Expired:
        throw new GoneException('The export has expired.');
      case ExportStatus.Completed:
        break;
    }
    if (!details.withinRetention) {
      throw new GoneException('The export has expired.');
    }
    const filename = `export-${details.id}.csv`;
    const file =
      details.fileKey === null || details.expiresAt === null
        ? null
        : await this.files.openDownload(details.fileKey, {
            filename,
            validUntil: details.expiresAt,
          });
    if (file === null) {
      this.logger.warn(
        `Export ${details.id} is Completed but its file is missing.`,
      );
      throw new GoneException(FILE_UNAVAILABLE_MESSAGE);
    }
    return { file, filename };
  }

  private async findOwnExport(
    userId: string,
    exportId: string,
  ): Promise<ExportDetails> {
    const details = await this.exportsRepository.findForUser(exportId, userId);
    if (details === null) {
      throw new NotFoundException(NOT_FOUND_MESSAGE);
    }
    return details;
  }

  /**
   * Creates an export request in the Pending state.
   *
   * Idempotency (scoped to the user, guaranteed by the unique index on
   * `(user_id, idempotency_key)`):
   * 1. New key (or no key): a new export is created.
   * 2. Existing key, same filters hash: the existing export is returned.
   * 3. Existing key, different filters hash: 409 Conflict.
   * 4. Different users may use the same key independently.
   *
   * Scheduling: after the export row is committed, its job is published to
   * RabbitMQ (publisher confirm) and `dispatched_at` is set. A replay
   * publishes only if the export is still Pending and was never dispatched
   * (an earlier publish failed); the row lock in dispatchOnce makes sure
   * concurrent requests publish it once. A 409 never publishes.
   * If publishing fails, 503 is returned and the export stays Pending and
   * undispatched: a retry with the same key, or ExportDispatchRetryTask,
   * publishes it later.
   */
  async createExport(
    userId: string,
    idempotencyKey: string | null,
    dto: CreateExportDto,
  ): Promise<ExportCreatedResponseDto> {
    const filters = this.normalizeFilters(dto);
    const filtersHash = computeFiltersHash(filters);

    for (let attempt = 1; attempt <= MAX_CREATE_ATTEMPTS; attempt++) {
      const result = await this.exportsRepository.insertOrFindByIdempotencyKey({
        userId,
        filters,
        filtersHash,
        idempotencyKey,
      });

      if (result.created) {
        this.logger.log(`Export ${result.row.id} created for user ${userId}.`);
        await this.dispatch(result.row.id);
        return { id: result.row.id, status: result.row.status };
      }

      const existing = result.row;
      if (existing === null) {
        // The conflicting export was deleted after our insert: try again.
        continue;
      }
      if (existing.filtersHash !== filtersHash) {
        throw new ConflictException(
          'Idempotency-Key has already been used with different filters.',
        );
      }
      if (
        existing.status === ExportStatus.Pending &&
        existing.dispatchedAt === null
      ) {
        // An earlier request created it but could not publish its job.
        await this.dispatch(existing.id);
      }
      return { id: existing.id, status: existing.status };
    }

    this.logger.error(
      `Could not create or find export for user ${userId} after ${MAX_CREATE_ATTEMPTS} attempts.`,
    );
    throw new InternalServerErrorException();
  }

  /** Publishes the export's job unless it was already; 503 on failure. */
  private async dispatch(exportId: string): Promise<void> {
    try {
      await this.dispatchService.dispatch(exportId);
    } catch (error) {
      if (error instanceof ExportDispatchError) {
        this.logger.warn(error.message);
        throw new ServiceUnavailableException(
          'The export could not be scheduled for processing. Retry the request later ' +
            '(with the same Idempotency-Key, if one was sent).',
        );
      }
      throw error;
    }
  }

  private normalizeFilters(dto: CreateExportDto): NormalizedExportFilters {
    try {
      return normalizeExportFilters(dto.filters);
    } catch (error) {
      if (error instanceof InvalidCustomerFiltersError) {
        throw new BadRequestException([`filters.${error.message}`]);
      }
      throw error;
    }
  }
}
