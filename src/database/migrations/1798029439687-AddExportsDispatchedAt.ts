import type { MigrationInterface, QueryRunner } from 'typeorm';

/**
 * Phase 05: records when an export's job was published to RabbitMQ.
 *
 * NULL means the job has not been confirmed by the broker yet; such Pending
 * exports are published again (see ExportDispatchService). Existing rows get
 * NULL: no export was published before this phase. Additive only; no
 * existing column, index or constraint changes.
 */
export class AddExportsDispatchedAt1798029439687 implements MigrationInterface {
  name = 'AddExportsDispatchedAt1798029439687';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      ALTER TABLE "exports"
        ADD "dispatched_at" TIMESTAMP WITH TIME ZONE
    `);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(
      `ALTER TABLE "exports" DROP COLUMN "dispatched_at"`,
    );
  }
}
