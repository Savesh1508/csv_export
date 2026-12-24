import type { ExportStatus } from '../export-status.enum.js';

/** Response of `POST /exports` (HTTP 202), for new and replayed requests. */
export interface ExportCreatedResponseDto {
  id: string;
  status: ExportStatus;
}
