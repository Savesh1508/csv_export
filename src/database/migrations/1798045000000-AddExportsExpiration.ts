import type { MigrationInterface, QueryRunner } from 'typeorm';

/**
 * Phase 09: expiration of completed exports.
 *
 * 1. Backfill: Completed exports created before this phase have no
 *    `expires_at` (the worker did not set it). They get
 *    `completed_at + 24 hours`, like every new completion, so they expire and
 *    are cleaned up like any other export instead of staying downloadable
 *    forever. One-way data change: `down` does not undo it (the values are
 *    indistinguishable from ones the worker sets).
 * 2. CHK_exports_completed_expires_at: a Completed export always has an
 *    expiration time. The cleanup query (`expires_at <= now()`) could never
 *    find a Completed export without one.
 * 3. IDX_exports_completed_expires_at_id: partial index for the cleanup scan
 *    `WHERE status = 'Completed' AND expires_at <= now() ORDER BY expires_at,
 *    id`. Only Completed rows (at most ~24 hours of exports) are indexed, so
 *    it stays small however many Expired / Failed rows accumulate; the
 *    existing (status, created_at) index cannot order or bound by
 *    expires_at.
 */
export class AddExportsExpiration1798045000000 implements MigrationInterface {
  name = 'AddExportsExpiration1798045000000';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      UPDATE "exports"
         SET "expires_at" = COALESCE("completed_at", "updated_at") + interval '24 hours',
             "updated_at" = now()
       WHERE "status" = 'Completed' AND "expires_at" IS NULL
    `);
    await queryRunner.query(`
      ALTER TABLE "exports"
        ADD CONSTRAINT "CHK_exports_completed_expires_at"
        CHECK ("status" <> 'Completed' OR "expires_at" IS NOT NULL)
    `);
    await queryRunner.query(`
      CREATE INDEX "IDX_exports_completed_expires_at_id"
        ON "exports" ("expires_at", "id")
        WHERE "status" = 'Completed'
    `);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(
      `DROP INDEX "public"."IDX_exports_completed_expires_at_id"`,
    );
    await queryRunner.query(
      `ALTER TABLE "exports" DROP CONSTRAINT "CHK_exports_completed_expires_at"`,
    );
  }
}
