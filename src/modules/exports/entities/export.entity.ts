import {
  Check,
  Column,
  CreateDateColumn,
  Entity,
  Index,
  PrimaryGeneratedColumn,
  UpdateDateColumn,
} from 'typeorm';
import {
  EXPORT_STATUS_ENUM_NAME,
  ExportStatus,
} from '../export-status.enum.js';

/**
 * Indexes:
 * - UNIQUE (user_id, idempotency_key): idempotency scoped to the user. NULL
 *   keys are distinct in PostgreSQL, so requests without a key never conflict.
 * - (user_id, created_at): a user's exports, newest first.
 * - (status, created_at): background/recovery scans by status in age order.
 * - (expires_at, id) WHERE status = 'Completed' (partial): the expiration
 *   cleanup scan, in expiration order.
 */
@Entity({ name: 'exports' })
@Index('UQ_exports_user_id_idempotency_key', ['userId', 'idempotencyKey'], {
  unique: true,
})
@Index('IDX_exports_user_id_created_at', ['userId', 'createdAt'])
@Index('IDX_exports_status_created_at', ['status', 'createdAt'])
@Index('IDX_exports_completed_expires_at_id', ['expiresAt', 'id'], {
  where: `"status" = 'Completed'`,
})
@Check('CHK_exports_attempts_non_negative', `"attempts" >= 0`)
@Check(
  'CHK_exports_total_records_non_negative',
  `"total_records" IS NULL OR "total_records" >= 0`,
)
@Check(
  'CHK_exports_processed_records_non_negative',
  `"processed_records" IS NULL OR "processed_records" >= 0`,
)
// A Completed export always has an expiration time (set with completed_at).
@Check(
  'CHK_exports_completed_expires_at',
  `"status" <> 'Completed' OR "expires_at" IS NOT NULL`,
)
export class Export {
  @PrimaryGeneratedColumn('uuid', { primaryKeyConstraintName: 'PK_exports' })
  id: string;

  @Column({ name: 'user_id', type: 'uuid' })
  userId: string;

  @Column({ type: 'jsonb' })
  filters: Record<string, unknown>;

  /** Hex-encoded SHA-256 of the normalized filters. */
  @Column({ name: 'filters_hash', type: 'varchar', length: 64 })
  filtersHash: string;

  @Column({
    name: 'idempotency_key',
    type: 'varchar',
    length: 255,
    nullable: true,
  })
  idempotencyKey: string | null;

  @Column({
    type: 'enum',
    enum: ExportStatus,
    enumName: EXPORT_STATUS_ENUM_NAME,
    default: ExportStatus.Pending,
  })
  status: ExportStatus;

  @Column({ name: 'file_key', type: 'varchar', length: 1024, nullable: true })
  fileKey: string | null;

  // BIGINT values are returned by the pg driver as strings, so no precision
  // is lost beyond Number.MAX_SAFE_INTEGER.
  @Column({ name: 'total_records', type: 'bigint', nullable: true })
  totalRecords: string | null;

  @Column({ name: 'processed_records', type: 'bigint', nullable: true })
  processedRecords: string | null;

  @Column({ type: 'integer', default: 0 })
  attempts: number;

  @Column({ name: 'error_message', type: 'text', nullable: true })
  errorMessage: string | null;

  /** When the export job was confirmed by RabbitMQ; null until then. */
  @Column({ name: 'dispatched_at', type: 'timestamptz', nullable: true })
  dispatchedAt: Date | null;

  @Column({ name: 'started_at', type: 'timestamptz', nullable: true })
  startedAt: Date | null;

  @Column({ name: 'completed_at', type: 'timestamptz', nullable: true })
  completedAt: Date | null;

  @Column({ name: 'expires_at', type: 'timestamptz', nullable: true })
  expiresAt: Date | null;

  @CreateDateColumn({ name: 'created_at', type: 'timestamptz' })
  createdAt: Date;

  @UpdateDateColumn({ name: 'updated_at', type: 'timestamptz' })
  updatedAt: Date;
}
