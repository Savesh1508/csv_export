// Phase 09 integration tests: expiration and cleanup.
//
// Runs against the compiled application (dist/) and a real PostgreSQL
// server (the one configured in .env / the environment), in a separate,
// throw-away database (EXPORT_TEST_DATABASE, default csv_export_p09_test)
// that is dropped and re-created with the migrations on every run. Export
// files go to a temporary directory. RabbitMQ is not needed.
//
//   npm run test:e2e
import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import {
  mkdir,
  mkdtemp,
  readFile,
  rm,
  stat,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, beforeEach, describe, test } from 'node:test';
import { randomUUID } from 'node:crypto';
import { GoneException, Logger, NotFoundException } from '@nestjs/common';
import pg from 'pg';
import 'reflect-metadata';
import { DataSource } from 'typeorm';

if (existsSync('.env')) {
  process.loadEnvFile('.env');
}

const dist = (path) => new URL(`../dist/${path}`, import.meta.url).href;
const { loadDatabaseConfig } = await import(dist('config/configuration.js'));
const { buildTypeOrmOptions } = await import(
  dist('database/typeorm.config.js')
);
const { Export } = await import(
  dist('modules/exports/entities/export.entity.js')
);
const { Customer } = await import(
  dist('modules/customers/entities/customer.entity.js')
);
const { ExportsRepository } = await import(
  dist('modules/exports/exports.repository.js')
);
const { ExportsService } = await import(
  dist('modules/exports/exports.service.js')
);
const { LocalExportFiles } = await import(
  dist('infrastructure/storage/local-export-files.js')
);
const { CustomersRepository } = await import(
  dist('modules/customers/customers.repository.js')
);
const { CustomersService } = await import(
  dist('modules/customers/customers.service.js')
);
const { ExportProcessor } = await import(
  dist('workers/export-worker/export-processor.service.js')
);
const { ExportCleanupTask } = await import(
  dist('workers/export-worker/export-cleanup.task.js')
);

Logger.overrideLogger(process.env.TEST_LOGS === 'true' ? undefined : false);

/** Runs one export job and returns only its outcome. */
async function outcomeOf(processor, exportId) {
  return (await processor.run(exportId, new AbortController().signal)).outcome;
}

const TEST_DATABASE = process.env.EXPORT_TEST_DATABASE || 'csv_export_p09_test';
const USER = '11111111-1111-4111-8111-111111111111';
const OTHER_USER = '22222222-2222-4222-8222-222222222222';

const baseConfig = loadDatabaseConfig();
const databaseConfig = { ...baseConfig, name: TEST_DATABASE };

let dataSource;
let filesDir;
let repository;
let files;
let service;
let processor;

function configService(values) {
  return { getOrThrow: (key) => values[key] };
}

function cleanupTask(overrides = {}, repo = repository) {
  const config = {
    enabled: false,
    intervalMs: 60_000,
    batchSize: 100,
    orphanFileMinAgeMs: 3_600_000,
    ...overrides,
  };
  return new ExportCleanupTask(
    configService({ exportCleanup: config }),
    repo,
    files,
  );
}

async function adminQuery(sql) {
  const client = new pg.Client({
    host: baseConfig.host,
    port: baseConfig.port,
    user: baseConfig.user,
    password: baseConfig.password,
    database: 'postgres',
  });
  await client.connect();
  try {
    await client.query(sql);
  } finally {
    await client.end();
  }
}

const q = (sql, params) => dataSource.query(sql, params);

async function row(id) {
  const rows = await q(
    `SELECT "status", "file_key", "completed_at", "expires_at", "attempts",
            extract(epoch FROM "expires_at" - "completed_at")::float8 AS "retention_s",
            "expires_at" = "completed_at" + interval '24 hours' AS "exactly_24h"
       FROM "exports" WHERE "id" = $1`,
    [id],
  );
  return rows[0];
}

async function insertExport({
  status = 'Pending',
  userId = USER,
  expiresIn = null, // SQL interval relative to now(), e.g. '-1 minute'
  withFile = status === 'Completed' || status === 'Expired',
  fileContent = 'id\r\n',
} = {}) {
  const id = randomUUID();
  const fileKey = withFile ? `${id}.csv` : null;
  const completed = status === 'Completed' || status === 'Expired';
  await q(
    `INSERT INTO "exports" ("id", "user_id", "filters", "filters_hash", "status",
                            "file_key", "attempts", "completed_at", "expires_at")
     VALUES ($1, $2, '{}'::jsonb, $3, $4, $5, $6,
             CASE WHEN $7 THEN now() END,
             CASE WHEN $8::interval IS NULL THEN NULL ELSE now() + $8::interval END)`,
    [
      id,
      userId,
      'a'.repeat(64),
      status,
      fileKey,
      status === 'Pending' ? 0 : 1,
      completed,
      expiresIn ?? (completed ? '24 hours' : null),
    ],
  );
  if (fileKey !== null) {
    await writeFile(join(filesDir, fileKey), fileContent);
  }
  return { id, fileKey, path: fileKey && join(filesDir, fileKey) };
}

async function readAll(stream) {
  const chunks = [];
  for await (const chunk of stream) {
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString('utf8');
}

async function setOld(path, ageMs = 2 * 3_600_000) {
  const time = new Date(Date.now() - ageMs);
  await utimes(path, time, time);
}

before(async () => {
  await adminQuery(`DROP DATABASE IF EXISTS "${TEST_DATABASE}" WITH (FORCE)`);
  await adminQuery(`CREATE DATABASE "${TEST_DATABASE}"`);
  dataSource = new DataSource(buildTypeOrmOptions(databaseConfig));
  await dataSource.initialize();
  await dataSource.runMigrations();

  filesDir = await mkdtemp(join(tmpdir(), 'p09-exports-'));
  files = new LocalExportFiles(
    configService({ exportFiles: { dir: filesDir } }),
  );
  repository = new ExportsRepository(dataSource.getRepository(Export));
  service = new ExportsService(repository, {}, files);
  const customersService = new CustomersService(
    new CustomersRepository(dataSource.getRepository(Customer)),
  );
  processor = new ExportProcessor(
    repository,
    customersService,
    files,
    configService({
      exportWorker: { batchSize: 2 },
      // Phase 11: the production default retry policy.
      exportRetry: { maxAttempts: 3, baseDelayMs: 5_000, maxDelayMs: 60_000 },
    }),
  );
  await q(
    `INSERT INTO "customers" ("first_name", "last_name", "email", "country")
     SELECT 'First' || g, 'Last' || g, 'c' || g || '@example.com', 'Uzbekistan'
       FROM generate_series(1, 5) AS g`,
  );
});

after(async () => {
  await dataSource?.destroy();
  if (filesDir !== undefined) {
    await rm(filesDir, { recursive: true, force: true });
  }
  if (process.env.EXPORT_TEST_KEEP_DATABASE !== 'true') {
    await adminQuery(`DROP DATABASE IF EXISTS "${TEST_DATABASE}" WITH (FORCE)`);
  }
});

describe('expiration timestamp', () => {
  test('a successful export gets expires_at = completed_at + 24 hours', async () => {
    const { id } = await insertExport();
    const outcome = await outcomeOf(processor, id);
    assert.equal(outcome, 'completed');
    const r = await row(id);
    assert.equal(r.status, 'Completed');
    assert.equal(r.exactly_24h, true);
    assert.equal(r.retention_s, 24 * 60 * 60);
    const [{ recent }] = await q(
      `SELECT "completed_at" > now() - interval '1 minute' AS "recent"
         FROM "exports" WHERE "id" = $1`,
      [id],
    );
    assert.equal(recent, true, 'counted from completion, not creation');
    assert.ok(existsSync(join(filesDir, `${id}.csv`)));
  });

  test('shutdown after the file is complete still records Completed (file kept)', async () => {
    const { id } = await insertExport();
    const controller = new AbortController();
    // Abort exactly when the complete file is published, as a shutdown that
    // arrives between the last write and the Completed update would.
    const abortingFiles = Object.create(files);
    abortingFiles.publish = async (file) => {
      const key = await files.publish(file);
      controller.abort();
      return key;
    };
    const abortingProcessor = new ExportProcessor(
      repository,
      new CustomersService(
        new CustomersRepository(dataSource.getRepository(Customer)),
      ),
      abortingFiles,
      configService({
        exportWorker: { batchSize: 2 },
        exportRetry: { maxAttempts: 3, baseDelayMs: 5_000, maxDelayMs: 60_000 },
      }),
    );
    const result = await abortingProcessor.run(id, controller.signal);
    assert.equal(controller.signal.aborted, true);
    assert.equal(result.outcome, 'completed');
    assert.equal((await row(id)).status, 'Completed');
    assert.ok(existsSync(join(filesDir, `${id}.csv`)));
  });

  test('a failed export gets no expiration', async () => {
    const { id } = await insertExport();
    const claimed = await repository.claimForProcessing(id);
    assert.equal(await repository.markFailed(claimed, 'Failed.'), true);
    const r = await row(id);
    assert.equal(r.status, 'Failed');
    assert.equal(r.expires_at, null);
    assert.equal(r.completed_at, null);
  });

  test('invalid stored filters: Failed through the worker, no expiration', async () => {
    const { id } = await insertExport();
    await q(`UPDATE "exports" SET "filters" = '{"bogus":1}' WHERE "id" = $1`, [
      id,
    ]);
    assert.equal(await outcomeOf(processor, id), 'failed');
    assert.equal((await row(id)).expires_at, null);
  });

  test('attempts fencing: a stale run cannot complete the export', async () => {
    const { id } = await insertExport();
    const claimed = await repository.claimForProcessing(id);
    const stale = { ...claimed, attempt: claimed.attempt - 1 };
    assert.equal(
      await repository.markCompleted(stale, {
        fileKey: `${id}.csv`,
        totalRecords: 1,
      }),
      false,
    );
    const r = await row(id);
    assert.equal(r.status, 'Processing');
    assert.equal(r.expires_at, null);
  });

  test('a repeated completion cannot extend the expiration', async () => {
    const { id } = await insertExport();
    const claimed = await repository.claimForProcessing(id);
    const result = { fileKey: `${id}.csv`, totalRecords: 1 };
    assert.equal(await repository.markCompleted(claimed, result), true);
    const first = await row(id);
    assert.equal(await repository.markCompleted(claimed, result), false);
    const second = await row(id);
    assert.equal(second.expires_at.getTime(), first.expires_at.getTime());
    assert.equal(second.completed_at.getTime(), first.completed_at.getTime());
    // Expired exports are not completed again either.
    await q(`UPDATE "exports" SET "status" = 'Expired' WHERE "id" = $1`, [id]);
    assert.equal(await repository.markCompleted(claimed, result), false);
    assert.equal(
      (await row(id)).expires_at.getTime(),
      first.expires_at.getTime(),
    );
  });

  test('the database refuses a Completed export without expires_at', async () => {
    const { id } = await insertExport();
    await assert.rejects(
      q(
        `UPDATE "exports" SET "status" = 'Completed', "completed_at" = now()
          WHERE "id" = $1`,
        [id],
      ),
      /CHK_exports_completed_expires_at/,
    );
  });
});

describe('download', () => {
  test('works before expiration', async () => {
    const { id } = await insertExport({
      status: 'Completed',
      expiresIn: '1 minute',
      fileContent: 'id\r\nabc\r\n',
    });
    const download = await service.openDownload(USER, id);
    assert.equal(await readAll(download.file.stream), 'id\r\nabc\r\n');
  });

  test('410 once expires_at has passed, even though cleanup has not run', async () => {
    const { id, path } = await insertExport({
      status: 'Completed',
      expiresIn: '-1 second',
    });
    await assert.rejects(service.openDownload(USER, id), GoneException);
    assert.equal((await row(id)).status, 'Completed', 'read only');
    assert.ok(existsSync(path));
  });

  test('410 exactly at expires_at (expires_at <= now())', async () => {
    const { id } = await insertExport({
      status: 'Completed',
      expiresIn: '1 minute',
    });
    // Within one transaction now() is fixed: expires_at = now() exactly.
    await dataSource.transaction(async (manager) => {
      await manager.query(
        `UPDATE "exports" SET "expires_at" = now() WHERE "id" = $1`,
        [id],
      );
      const [r] = await manager.query(
        `SELECT COALESCE("expires_at" > now(), false) AS "open" FROM "exports" WHERE "id" = $1`,
        [id],
      );
      assert.equal(r.open, false);
    });
    await assert.rejects(service.openDownload(USER, id), GoneException);
  });

  test('410 for an Expired export', async () => {
    const { id } = await insertExport({
      status: 'Expired',
      expiresIn: '-1 hour',
      withFile: false,
    });
    await assert.rejects(service.openDownload(USER, id), GoneException);
  });

  test("another user's export: the same 404 as a nonexistent one", async () => {
    const { id } = await insertExport({
      status: 'Completed',
      expiresIn: '1 hour',
    });
    const errorOf = (promise) =>
      promise.then(
        () => assert.fail('expected an error'),
        (error) => error,
      );
    const other = await errorOf(service.openDownload(OTHER_USER, id));
    const missing = await errorOf(service.openDownload(USER, randomUUID()));
    assert.ok(other instanceof NotFoundException);
    assert.deepEqual(other.getResponse(), missing.getResponse());
  });

  test('a download in progress finishes when cleanup deletes the file', async () => {
    const content = 'x'.repeat(4 * 1024 * 1024);
    const { id, path } = await insertExport({
      status: 'Completed',
      expiresIn: '1 minute',
      fileContent: content,
    });
    const download = await service.openDownload(USER, id);
    // Other tests left expired exports behind: count only this one.
    await q(
      `UPDATE "exports" SET "status" = 'Expired'
        WHERE "status" = 'Completed' AND "expires_at" <= now()`,
    );
    await q(
      `UPDATE "exports" SET "expires_at" = now() - interval '1 second' WHERE "id" = $1`,
      [id],
    );
    const summary = await cleanupTask().runOnce({ sweepOrphans: false });
    assert.equal(summary.filesDeleted, 1);
    assert.equal(existsSync(path), false);
    assert.equal((await readAll(download.file.stream)).length, content.length);
    assert.equal((await row(id)).status, 'Expired');
  });
});

describe('cleanup of expired exports', () => {
  beforeEach(async () => {
    // Each test starts with no expired Completed exports left by others.
    await q(
      `UPDATE "exports" SET "status" = 'Expired'
        WHERE "status" = 'Completed' AND "expires_at" <= now()`,
    );
  });

  test('deletes the files of expired exports and marks them Expired; nothing else changes', async () => {
    const expired = await insertExport({
      status: 'Completed',
      expiresIn: '-1 minute',
    });
    const valid = await insertExport({
      status: 'Completed',
      expiresIn: '1 hour',
    });
    const pending = await insertExport();
    const failed = await insertExport({ status: 'Failed' });
    const before = await row(expired.id);

    const summary = await cleanupTask().runOnce({ sweepOrphans: false });
    assert.equal(summary.succeeded, true);
    assert.equal(summary.expiredFound, 1);
    assert.equal(summary.filesDeleted, 1);
    assert.equal(summary.markedExpired, 1);

    const after = await row(expired.id);
    assert.equal(after.status, 'Expired');
    assert.equal(after.expires_at.getTime(), before.expires_at.getTime());
    assert.equal(existsSync(expired.path), false);
    assert.equal((await row(valid.id)).status, 'Completed');
    assert.ok(existsSync(valid.path));
    assert.equal((await row(pending.id)).status, 'Pending');
    assert.equal((await row(failed.id)).status, 'Failed');
    await assert.rejects(service.openDownload(USER, expired.id), GoneException);
    await service
      .openDownload(USER, valid.id)
      .then((download) => download.file.stream.destroy());
  });

  test('is idempotent: a second run changes nothing', async () => {
    const expired = await insertExport({
      status: 'Completed',
      expiresIn: '-1 minute',
    });
    await cleanupTask().runOnce({ sweepOrphans: false });
    const first = await row(expired.id);
    const summary = await cleanupTask().runOnce({ sweepOrphans: false });
    assert.equal(summary.expiredFound, 0);
    assert.equal(summary.markedExpired, 0);
    assert.deepEqual(await row(expired.id), first);
  });

  test('scenario C: an already missing file still expires the export', async () => {
    const expired = await insertExport({
      status: 'Completed',
      expiresIn: '-1 minute',
    });
    await rm(expired.path);
    const summary = await cleanupTask().runOnce({ sweepOrphans: false });
    assert.equal(summary.filesMissing, 1);
    assert.equal(summary.markedExpired, 1);
    assert.equal((await row(expired.id)).status, 'Expired');
  });

  test('scenario A/E: file deleted but the status update lost -> the next run expires it', async () => {
    const expired = await insertExport({
      status: 'Completed',
      expiresIn: '-1 minute',
    });
    // Simulates a crash after the file is deleted, before the commit.
    await assert.rejects(
      repository.expireOnce(expired.id, async (fileKey) => {
        await files.delete(fileKey);
        throw new Error('simulated crash');
      }),
      /simulated crash/,
    );
    assert.equal((await row(expired.id)).status, 'Completed');
    assert.equal(existsSync(expired.path), false);

    const summary = await cleanupTask().runOnce({ sweepOrphans: false });
    assert.equal(summary.filesMissing, 1);
    assert.equal((await row(expired.id)).status, 'Expired');
  });

  test('scenario B: a deletion error keeps the export Completed; a later run retries', async () => {
    const expired = await insertExport({
      status: 'Completed',
      expiresIn: '-1 minute',
      withFile: false,
    });
    await q(`UPDATE "exports" SET "file_key" = $2 WHERE "id" = $1`, [
      expired.id,
      `${expired.id}.csv`,
    ]);
    // A directory under the file's name: unlink fails (EPERM / EISDIR), and
    // the name still exists afterwards.
    const path = join(filesDir, `${expired.id}.csv`);
    await mkdir(path);
    const other = await insertExport({
      status: 'Completed',
      expiresIn: '-30 seconds',
    });

    const summary = await cleanupTask().runOnce({ sweepOrphans: false });
    assert.equal(summary.deleteFailures, 1);
    assert.equal(summary.markedExpired, 1, 'the other export is not blocked');
    assert.equal((await row(expired.id)).status, 'Completed');
    assert.equal((await row(other.id)).status, 'Expired');
    assert.ok(existsSync(path));
    await assert.rejects(service.openDownload(USER, expired.id), GoneException);

    await rm(path, { recursive: true });
    await writeFile(path, 'id\r\n');
    const retry = await cleanupTask().runOnce({ sweepOrphans: false });
    assert.equal(retry.filesDeleted, 1);
    assert.equal((await row(expired.id)).status, 'Expired');
    assert.equal(existsSync(path), false);
  });

  test('bounded batches: every expired export is handled, failures do not loop', async () => {
    const exports = [];
    for (let i = 0; i < 7; i++) {
      exports.push(
        await insertExport({
          status: 'Completed',
          expiresIn: `-${i + 1} minutes`,
        }),
      );
    }
    // One of them cannot be deleted.
    await rm(exports[3].path);
    await mkdir(exports[3].path);
    const seenLimits = [];
    const spy = Object.create(repository);
    spy.findExpiredCompleted = (cursor, limit) => {
      seenLimits.push(limit);
      return repository.findExpiredCompleted(cursor, limit);
    };
    const summary = await cleanupTask({ batchSize: 2 }, spy).runOnce({
      sweepOrphans: false,
    });
    assert.deepEqual(seenLimits, [2, 2, 2, 2]);
    assert.equal(summary.expiredFound, 7);
    assert.equal(summary.markedExpired, 6);
    assert.equal(summary.deleteFailures, 1);
    await rm(exports[3].path, { recursive: true });
  });

  test('scenario D: a row locked by another cleanup is skipped, never handled twice', async () => {
    const locked = await insertExport({
      status: 'Completed',
      expiresIn: '-1 minute',
    });
    const runner = dataSource.createQueryRunner();
    await runner.connect();
    await runner.startTransaction();
    try {
      await runner.query(`SELECT 1 FROM "exports" WHERE "id" = $1 FOR UPDATE`, [
        locked.id,
      ]);
      const summary = await cleanupTask().runOnce({ sweepOrphans: false });
      assert.equal(summary.skipped, 1);
      assert.equal(summary.markedExpired, 0);
      assert.ok(existsSync(locked.path), 'file untouched while locked');
    } finally {
      await runner.rollbackTransaction();
      await runner.release();
    }
    const summary = await cleanupTask().runOnce({ sweepOrphans: false });
    assert.equal(summary.markedExpired, 1);
  });

  test('scenario D: concurrent cleanup runs expire each export exactly once', async () => {
    const exports = [];
    for (let i = 0; i < 30; i++) {
      exports.push(
        await insertExport({ status: 'Completed', expiresIn: '-1 minute' }),
      );
    }
    const summaries = await Promise.all(
      [1, 2, 3].map(() =>
        cleanupTask({ batchSize: 5 }).runOnce({ sweepOrphans: false }),
      ),
    );
    const total = (key) => summaries.reduce((sum, s) => sum + s[key], 0);
    assert.equal(total('markedExpired'), 30);
    assert.equal(total('filesDeleted'), 30);
    assert.equal(total('filesMissing'), 0, 'no file handled by two runs');
    assert.equal(total('deleteFailures'), 0);
    for (const e of exports) {
      assert.equal((await row(e.id)).status, 'Expired');
      assert.equal(existsSync(e.path), false);
    }
  });

  test('a database error ends the run without throwing', async () => {
    const broken = Object.create(repository);
    broken.findExpiredCompleted = () =>
      Promise.reject(new Error('connection refused'));
    const summary = await cleanupTask({}, broken).runOnce({
      sweepOrphans: false,
    });
    assert.equal(summary.succeeded, false);
  });

  test('the cleanup scan uses the partial index', async () => {
    // The test table is tiny, so sequential scans are disabled to see which
    // index the planner can use for the query.
    const plan = await dataSource.transaction(async (manager) => {
      await manager.query('SET LOCAL enable_seqscan = off');
      return manager.query(
        `EXPLAIN SELECT "id" FROM "exports"
          WHERE "status" = 'Completed' AND "expires_at" <= now()
          ORDER BY "expires_at", "id" LIMIT 100`,
      );
    });
    const text = plan.map((r) => r['QUERY PLAN']).join('\n');
    assert.match(text, /IDX_exports_completed_expires_at_id/);
    assert.doesNotMatch(text, /Sort/);
  });
});

describe('leftover files', () => {
  test('deletes old temporary and orphaned files only when safe', async () => {
    const tmp = (id) => join(filesDir, `${id}.csv.${randomUUID()}.tmp`);
    const failed = await insertExport({ status: 'Failed' });
    const processing = await insertExport({ status: 'Processing' });
    const completed = await insertExport({
      status: 'Completed',
      expiresIn: '1 hour',
    });
    const expired = await insertExport({
      status: 'Expired',
      expiresIn: '-1 hour',
      withFile: false,
    });
    const expired2 = await insertExport({
      status: 'Expired',
      expiresIn: '-1 hour',
      withFile: false,
    });

    const cases = {
      oldTmpOfFailed: { path: tmp(failed.id), old: true, kept: false },
      recentTmpOfFailed: { path: tmp(failed.id), old: false, kept: true },
      oldTmpOfProcessing: { path: tmp(processing.id), old: true, kept: true },
      oldTmpOfUnknown: { path: tmp(randomUUID()), old: true, kept: true },
      oldCsvOfFailed: {
        path: join(filesDir, `${failed.id}.csv`),
        old: true,
        kept: false,
      },
      oldCsvOfExpired: {
        path: join(filesDir, `${expired.id}.csv`),
        old: true,
        kept: false,
      },
      oldCsvOfCompleted: { path: completed.path, old: true, kept: true },
      oldCsvOfProcessing: {
        path: join(filesDir, `${processing.id}.csv`),
        old: true,
        kept: true,
      },
      upperCaseName: {
        path: join(filesDir, `${expired2.id.toUpperCase()}.CSV`),
        old: true,
        kept: true,
      },
      unrelatedTmp: {
        path: join(filesDir, `${failed.id}.tmp`),
        old: true,
        kept: true,
      },
      unrelatedFile: {
        path: join(filesDir, 'notes.txt'),
        old: true,
        kept: true,
      },
    };
    for (const c of Object.values(cases)) {
      if (!existsSync(c.path)) {
        await writeFile(c.path, 'x');
      }
      if (c.old) {
        await setOld(c.path);
      }
    }
    // A directory named like an export file is never touched.
    const dirLike = join(filesDir, `${failed.id}.csv.${randomUUID()}.tmp`);
    await mkdir(dirLike);
    await setOld(dirLike);

    const summary = await cleanupTask({ batchSize: 3 }).runOnce({
      sweepOrphans: true,
    });
    assert.equal(summary.succeeded, true);
    for (const [name, c] of Object.entries(cases)) {
      assert.equal(existsSync(c.path), c.kept, name);
    }
    assert.ok((await stat(dirLike)).isDirectory());
    assert.equal(summary.orphanFilesDeleted, 3);
    assert.equal((await row(completed.id)).status, 'Completed');
    assert.equal(await readFile(completed.path, 'utf8'), 'id\r\n');
  });

  test('an orphan sweep is skipped while its export row is locked', async () => {
    const failed = await insertExport({ status: 'Failed' });
    const path = join(filesDir, `${failed.id}.csv.${randomUUID()}.tmp`);
    await writeFile(path, 'x');
    await setOld(path);
    const runner = dataSource.createQueryRunner();
    await runner.connect();
    await runner.startTransaction();
    try {
      await runner.query(`SELECT 1 FROM "exports" WHERE "id" = $1 FOR UPDATE`, [
        failed.id,
      ]);
      await cleanupTask().runOnce({ sweepOrphans: true });
      assert.ok(existsSync(path));
    } finally {
      await runner.rollbackTransaction();
      await runner.release();
    }
    await cleanupTask().runOnce({ sweepOrphans: true });
    assert.equal(existsSync(path), false);
  });
});

describe('filesystem safety', () => {
  // Keys that must never be turned into a path: traversal (both separators),
  // absolute paths, names that are not `<uuid>.csv`, and an empty key.
  const INVALID_KEYS = [
    '../victim.csv',
    '..\\victim.csv',
    '/tmp/victim.csv',
    'C:/victim.csv',
    `${USER}/../../victim.csv`,
    `${USER}.csv/../../victim.csv`,
    'victim.csv',
    '',
  ];

  test('invalid file keys are rejected before any path is built', async () => {
    // The storage directory is a subdirectory, so `../victim.csv` would
    // resolve to a real file if a key were joined without validation.
    const storeDir = join(filesDir, 'store');
    await mkdir(storeDir, { recursive: true });
    const victim = join(filesDir, 'victim.csv');
    await writeFile(victim, 'secret');
    const store = new LocalExportFiles(
      configService({ exportFiles: { dir: storeDir } }),
    );
    for (const key of INVALID_KEYS) {
      await assert.rejects(
        store.delete(key),
        /Invalid export file key|not a UUID/,
        `delete ${key}`,
      );
      await assert.rejects(
        store.openForReading(key),
        /Invalid export file key|not a UUID/,
        `open ${key}`,
      );
    }
    assert.equal(await readFile(victim, 'utf8'), 'secret');
    await rm(victim);
  });

  test('cleanup never follows an invalid stored file key; the export stays Completed', async () => {
    const victim = join(filesDir, '..', `p09-victim-${randomUUID()}.csv`);
    await writeFile(victim, 'secret');
    const poisoned = await insertExport({
      status: 'Completed',
      expiresIn: '-1 minute',
      withFile: false,
    });
    const key = `../${victim.split(/[\\/]/).pop()}`;
    await q(`UPDATE "exports" SET "file_key" = $2 WHERE "id" = $1`, [
      poisoned.id,
      key,
    ]);
    try {
      const summary = await cleanupTask().runOnce({ sweepOrphans: false });
      assert.equal(summary.succeeded, true);
      assert.equal(summary.deleteFailures, 1);
      assert.equal(summary.markedExpired, 0);
      assert.equal((await row(poisoned.id)).status, 'Completed');
      assert.equal(await readFile(victim, 'utf8'), 'secret');
      // Downloads refuse it too (expired first; the key is never opened).
      await assert.rejects(
        service.openDownload(USER, poisoned.id),
        GoneException,
      );
    } finally {
      await q(`UPDATE "exports" SET "status" = 'Expired' WHERE "id" = $1`, [
        poisoned.id,
      ]);
      await rm(victim, { force: true });
    }
  });

  test('download never opens an invalid stored file key of a valid export', async () => {
    const victim = join(filesDir, '..', `p09-victim-${randomUUID()}.csv`);
    await writeFile(victim, 'secret');
    const poisoned = await insertExport({
      status: 'Completed',
      expiresIn: '1 hour',
      withFile: false,
    });
    await q(`UPDATE "exports" SET "file_key" = $2 WHERE "id" = $1`, [
      poisoned.id,
      `../${victim.split(/[\\/]/).pop()}`,
    ]);
    try {
      await assert.rejects(
        service.openDownload(USER, poisoned.id),
        /Invalid export file key|not a UUID/,
      );
    } finally {
      await q(`UPDATE "exports" SET "status" = 'Expired' WHERE "id" = $1`, [
        poisoned.id,
      ]);
      await rm(victim, { force: true });
    }
  });
});
