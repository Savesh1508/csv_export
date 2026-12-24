import type { MigrationInterface, QueryRunner } from 'typeorm';

/**
 * Initial schema: export status enum, customers and exports tables, indexes.
 *
 * UUID defaults use gen_random_uuid(), built into PostgreSQL 13+ (no extension).
 */
export class InitialSchema1798027396828 implements MigrationInterface {
  name = 'InitialSchema1798027396828';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      CREATE TYPE "public"."export_status_enum" AS ENUM (
        'Pending', 'Processing', 'Completed', 'Failed', 'Expired'
      )
    `);

    await queryRunner.query(`
      CREATE TABLE "customers" (
        "id"         uuid                     NOT NULL DEFAULT gen_random_uuid(),
        "first_name" character varying(100)   NOT NULL,
        "last_name"  character varying(100)   NOT NULL,
        "email"      character varying(255)   NOT NULL,
        "country"    character varying(100)   NOT NULL,
        "created_at" TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
        "updated_at" TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
        CONSTRAINT "PK_customers" PRIMARY KEY ("id")
      )
    `);
    // Export query: country = ? AND created_at range, keyset order (created_at, id).
    await queryRunner.query(`
      CREATE INDEX "IDX_customers_country_created_at_id"
        ON "customers" ("country", "created_at", "id")
    `);
    // Same query without a country filter.
    await queryRunner.query(`
      CREATE INDEX "IDX_customers_created_at_id"
        ON "customers" ("created_at", "id")
    `);

    await queryRunner.query(`
      CREATE TABLE "exports" (
        "id"                uuid                          NOT NULL DEFAULT gen_random_uuid(),
        "user_id"           uuid                          NOT NULL,
        "filters"           jsonb                         NOT NULL,
        "filters_hash"      character varying(64)         NOT NULL,
        "idempotency_key"   character varying(255),
        "status"            "public"."export_status_enum" NOT NULL DEFAULT 'Pending',
        "file_key"          character varying(1024),
        "total_records"     bigint,
        "processed_records" bigint,
        "attempts"          integer                       NOT NULL DEFAULT 0,
        "error_message"     text,
        "started_at"        TIMESTAMP WITH TIME ZONE,
        "completed_at"      TIMESTAMP WITH TIME ZONE,
        "expires_at"        TIMESTAMP WITH TIME ZONE,
        "created_at"        TIMESTAMP WITH TIME ZONE      NOT NULL DEFAULT now(),
        "updated_at"        TIMESTAMP WITH TIME ZONE      NOT NULL DEFAULT now(),
        CONSTRAINT "PK_exports" PRIMARY KEY ("id"),
        CONSTRAINT "CHK_exports_attempts_non_negative"
          CHECK ("attempts" >= 0),
        CONSTRAINT "CHK_exports_total_records_non_negative"
          CHECK ("total_records" IS NULL OR "total_records" >= 0),
        CONSTRAINT "CHK_exports_processed_records_non_negative"
          CHECK ("processed_records" IS NULL OR "processed_records" >= 0)
      )
    `);
    // Idempotency scoped to the user. NULL keys are distinct (PostgreSQL default),
    // so requests without an Idempotency-Key never conflict with each other.
    await queryRunner.query(`
      CREATE UNIQUE INDEX "UQ_exports_user_id_idempotency_key"
        ON "exports" ("user_id", "idempotency_key")
    `);
    // A user's exports ordered by creation time.
    await queryRunner.query(`
      CREATE INDEX "IDX_exports_user_id_created_at"
        ON "exports" ("user_id", "created_at")
    `);
    // Background and recovery scans by status in age order.
    await queryRunner.query(`
      CREATE INDEX "IDX_exports_status_created_at"
        ON "exports" ("status", "created_at")
    `);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    // Reverse dependency order: indexes, then tables, then the enum type that
    // the exports table depends on.
    await queryRunner.query(
      `DROP INDEX "public"."IDX_exports_status_created_at"`,
    );
    await queryRunner.query(
      `DROP INDEX "public"."IDX_exports_user_id_created_at"`,
    );
    await queryRunner.query(
      `DROP INDEX "public"."UQ_exports_user_id_idempotency_key"`,
    );
    await queryRunner.query(`DROP TABLE "exports"`);
    await queryRunner.query(
      `DROP INDEX "public"."IDX_customers_created_at_id"`,
    );
    await queryRunner.query(
      `DROP INDEX "public"."IDX_customers_country_created_at_id"`,
    );
    await queryRunner.query(`DROP TABLE "customers"`);
    await queryRunner.query(`DROP TYPE "public"."export_status_enum"`);
  }
}
