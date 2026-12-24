/**
 * Export lifecycle states. The values are stored as-is in the PostgreSQL enum
 * type `export_status_enum`; keep this enum and the migrations in sync.
 */
export enum ExportStatus {
  Pending = 'Pending',
  Processing = 'Processing',
  Completed = 'Completed',
  Failed = 'Failed',
  Expired = 'Expired',
}

export const EXPORT_STATUS_ENUM_NAME = 'export_status_enum';
