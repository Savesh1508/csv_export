// Core export flows (Phases 03-08): filter rules and hash, CSV encoding,
// keyset pagination, idempotent creation and dispatch, and the HTTP layer
// (header / body validation, ownership, download).
//
// Runs against the compiled application (dist/) and a real PostgreSQL
// server, in a separate, throw-away database (EXPORT_CORE_TEST_DATABASE,
// default csv_export_core_test) that is dropped and re-created with the
// migrations on every run. RabbitMQ is replaced by an in-memory publisher.
// Export files go to a temporary directory.
//
//   npm run test:e2e
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { after, before, beforeEach, describe, test } from 'node:test';
import {
  ConflictException,
  Logger,
  Module,
  ServiceUnavailableException,
} from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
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
const { toCustomerCriteria, InvalidCustomerFiltersError } = await import(
  dist('modules/customers/customer-filters.js')
);
const { CustomersRepository } = await import(
  dist('modules/customers/customers.repository.js')
);
const { CustomersService } = await import(
  dist('modules/customers/customers.service.js')
);
const { normalizeExportFilters, computeFiltersHash } = await import(
  dist('modules/exports/export-filters.js')
);
const { ExportsRepository } = await import(
  dist('modules/exports/exports.repository.js')
);
const { ExportsService } = await import(
  dist('modules/exports/exports.service.js')
);
const { ExportsController } = await import(
  dist('modules/exports/exports.controller.js')
);
const { ExportDispatchService } = await import(
  dist('modules/exports/messaging/export-dispatch.service.js')
);
const { RabbitMqPublishError } = await import(
  dist('infrastructure/rabbitmq/rabbitmq.errors.js')
);
const { LocalExportFiles } = await import(
  dist('infrastructure/storage/local-export-files.js')
);
const { CustomerCsvTransform } = await import(
  dist('workers/export-worker/export-csv.js')
);
const { parseStoredFilters } = await import(
  dist('workers/export-worker/export-processor.service.js')
);

Logger.overrideLogger(process.env.TEST_LOGS === 'true' ? undefined : false);

const TEST_DATABASE =
  process.env.EXPORT_CORE_TEST_DATABASE || 'csv_export_core_test';
const USER = '11111111-1111-4111-8111-111111111111';
const OTHER_USER = '22222222-2222-4222-8222-222222222222';

const baseConfig = loadDatabaseConfig();

let dataSource;
let filesDir;
let repository;
let customersService;
let service;
/** In-memory stand-in for ExportJobPublisher. */
const publisher = {
  published: [],
  failing: false,
  isReady: () => true,
  async publish(exportId) {
    if (this.failing) {
      throw new RabbitMqPublishError('RabbitMQ is not connected.');
    }
    this.published.push(exportId);
  },
};
let app;
let baseUrl;

function configService(values) {
  return { getOrThrow: (key) => values[key] };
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

/** Encodes batches of customers with the worker's CSV transform. */
async function toCsv(batches) {
  const chunks = [];
  for await (const chunk of Readable.from(batches, {
    objectMode: true,
  }).pipe(new CustomerCsvTransform())) {
    chunks.push(chunk.text);
  }
  return chunks.join('');
}

function customer(overrides = {}) {
  return {
    id: '00000000-0000-4000-8000-000000000001',
    firstName: 'Ann',
    lastName: 'Lee',
    email: 'ann@example.com',
    country: 'Uzbekistan',
    createdAt: new Date('2026-01-02T03:04:05.678Z'),
    ...overrides,
  };
}

function http(method, path, { userId = USER, headers = {}, body } = {}) {
  return fetch(`${baseUrl}${path}`, {
    method,
    headers: {
      ...(userId === null ? {} : { 'X-User-Id': userId }),
      ...(body === undefined ? {} : { 'Content-Type': 'application/json' }),
      ...headers,
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
}

before(async () => {
  await adminQuery(`DROP DATABASE IF EXISTS "${TEST_DATABASE}" WITH (FORCE)`);
  await adminQuery(`CREATE DATABASE "${TEST_DATABASE}"`);
  dataSource = new DataSource(
    buildTypeOrmOptions({ ...baseConfig, name: TEST_DATABASE }),
  );
  await dataSource.initialize();
  await dataSource.runMigrations();

  filesDir = await mkdtemp(join(tmpdir(), 'core-exports-'));
  const files = new LocalExportFiles(
    configService({ exportFiles: { dir: filesDir } }),
  );
  repository = new ExportsRepository(dataSource.getRepository(Export));
  customersService = new CustomersService(
    new CustomersRepository(dataSource.getRepository(Customer)),
  );
  service = new ExportsService(
    repository,
    new ExportDispatchService(repository, publisher),
    files,
  );

  // The real controller (decorators, pipes, ValidationPipe) over the service.
  class TestModule {}
  Module({
    controllers: [ExportsController],
    providers: [{ provide: ExportsService, useValue: service }],
  })(TestModule);
  app = await NestFactory.create(TestModule, { logger: false });
  app.setGlobalPrefix('api');
  await app.listen(0, '127.0.0.1');
  baseUrl = `http://127.0.0.1:${app.getHttpServer().address().port}/api`;
});

after(async () => {
  await app?.close();
  await dataSource?.destroy();
  if (filesDir !== undefined) {
    await rm(filesDir, { recursive: true, force: true });
  }
  if (process.env.EXPORT_TEST_KEEP_DATABASE !== 'true') {
    await adminQuery(`DROP DATABASE IF EXISTS "${TEST_DATABASE}" WITH (FORCE)`);
  }
});

beforeEach(() => {
  publisher.published = [];
  publisher.failing = false;
});

describe('filters: normalization, validation and hash', () => {
  test('country is trimmed, null and absent filters are the same request', () => {
    assert.deepEqual(
      normalizeExportFilters({
        country: '  Uzbekistan ',
        createdAtFrom: null,
        createdAtTo: '2026-11-05',
      }),
      { country: 'Uzbekistan', createdAtTo: '2026-11-05' },
    );
    assert.equal(
      computeFiltersHash(normalizeExportFilters({ country: null })),
      computeFiltersHash(normalizeExportFilters({})),
    );
  });

  test('the hash does not depend on key order and is SHA-256 hex', () => {
    const a = computeFiltersHash({ country: 'X', createdAtFrom: '2026-01-01' });
    const b = computeFiltersHash({ createdAtFrom: '2026-01-01', country: 'X' });
    assert.equal(a, b);
    assert.match(a, /^[0-9a-f]{64}$/);
    assert.notEqual(a, computeFiltersHash({ country: 'x' }), 'case-sensitive');
  });

  test('invalid filters are rejected', () => {
    for (const input of [
      { country: '   ' },
      { createdAtFrom: '2026-02-30' },
      { createdAtTo: '2026-13-01' },
      { createdAtFrom: '2026-02-02', createdAtTo: '2026-02-01' },
    ]) {
      assert.throws(
        () => normalizeExportFilters(input),
        InvalidCustomerFiltersError,
        JSON.stringify(input),
      );
    }
    // A single day (from == to) is valid.
    normalizeExportFilters({
      createdAtFrom: '2026-02-01',
      createdAtTo: '2026-02-01',
    });
  });

  test('date bounds are inclusive whole UTC days (half-open range)', () => {
    assert.deepEqual(
      toCustomerCriteria({
        createdAtFrom: '2026-01-01',
        createdAtTo: '2026-11-05',
      }),
      {
        createdAtFrom: new Date('2026-01-01T00:00:00.000Z'),
        createdAtBefore: new Date('2026-11-06T00:00:00.000Z'),
      },
    );
  });
});

describe('CSV encoding', () => {
  test('an empty export is the header row only (CRLF)', async () => {
    assert.equal(
      await toCsv([]),
      'id,first_name,last_name,email,country,created_at\r\n',
    );
  });

  test('rows are RFC 4180: quoting of commas, quotes and line breaks', async () => {
    const csv = await toCsv([
      [
        customer({ firstName: 'A, B', lastName: 'say "hi"' }),
        customer({ firstName: 'two\nlines', lastName: 'cr\ronly' }),
      ],
    ]);
    const lines = csv.split('\r\n');
    assert.equal(
      lines[1],
      '00000000-0000-4000-8000-000000000001,"A, B","say ""hi""",' +
        'ann@example.com,Uzbekistan,2026-01-02T03:04:05.678Z',
    );
    assert.ok(csv.includes('"two\nlines","cr\ronly"'));
    assert.ok(csv.endsWith('\r\n'));
  });

  test('formula injection is neutralized with a leading quote', async () => {
    const values = ['=1+1', '+SUM(A1)', '-2', '@cmd', '\tx', '\ry'];
    const csv = await toCsv([
      values.map((firstName, i) =>
        customer({ id: `00000000-0000-4000-8000-00000000000${i}`, firstName }),
      ),
    ]);
    for (const value of values) {
      assert.ok(
        csv.includes(`'${value}`),
        `${JSON.stringify(value)} not neutralized`,
      );
    }
    assert.ok(!/,=1\+1/.test(csv));
  });

  test('the header is written once across batches', async () => {
    const csv = await toCsv([[customer()], [], [customer()]]);
    assert.equal(csv.match(/^id,first_name/gm).length, 1);
    assert.equal(csv.split('\r\n').length, 4); // header, 2 rows, trailing ''
  });
});

describe('keyset pagination', () => {
  test('every match exactly once, in (created_at, id) order, across ties and sub-millisecond gaps', async () => {
    const country = `Keyset-${randomUUID()}`;
    // 7 rows share one timestamp, 3 differ from it by microseconds only, plus
    // rows on and just outside both date bounds.
    await q(
      `INSERT INTO "customers" ("first_name", "last_name", "email", "country", "created_at")
       SELECT 'F', 'L', 'k' || g || '@example.com', $1,
              CASE
                WHEN g <= 7  THEN timestamptz '2026-03-01 10:00:00.123456+00'
                WHEN g <= 10 THEN timestamptz '2026-03-01 10:00:00.123456+00'
                                  + (g - 7) * interval '1 microsecond'
                WHEN g = 11  THEN timestamptz '2026-01-01 00:00:00+00'
                WHEN g = 12  THEN timestamptz '2026-11-05 23:59:59.999999+00'
                WHEN g = 13  THEN timestamptz '2025-12-31 23:59:59.999999+00'
                ELSE              timestamptz '2026-11-06 00:00:00+00'
              END
         FROM generate_series(1, 14) AS g`,
      [country],
    );
    const expected = (
      await q(
        `SELECT "id" FROM "customers"
          WHERE "country" = $1
            AND "created_at" >= '2026-01-01' AND "created_at" < '2026-11-06'
          ORDER BY "created_at", "id"`,
        [country],
      )
    ).map((r) => r.id);
    assert.equal(expected.length, 12);

    const batches = [];
    for await (const batch of customersService.readBatchesByFilters(
      { country, createdAtFrom: '2026-01-01', createdAtTo: '2026-11-05' },
      3,
    )) {
      batches.push(batch.map((c) => c.id));
    }
    assert.ok(batches.every((b) => b.length <= 3));
    assert.deepEqual(batches.flat(), expected);
  });

  test('invalid batch sizes and filters fail before any query', () => {
    assert.throws(
      () => customersService.readBatchesByFilters({}, 0),
      InvalidCustomerFiltersError,
    );
    assert.throws(
      () => customersService.readBatchesByFilters({}, 10_001),
      InvalidCustomerFiltersError,
    );
    assert.throws(
      () =>
        customersService.readBatchesByFilters({ createdAtFrom: 'x' }, 1_000),
      InvalidCustomerFiltersError,
    );
  });
});

describe('export creation: idempotency and dispatch', () => {
  const dto = (country = 'Uzbekistan') => ({ filters: { country } });

  test('same key and filters: the same export, published once', async () => {
    const key = randomUUID();
    const first = await service.createExport(USER, key, dto());
    const replay = await service.createExport(USER, key, dto(' Uzbekistan '));
    assert.deepEqual(replay, first);
    assert.deepEqual(first, { id: first.id, status: 'Pending' });
    assert.deepEqual(publisher.published, [first.id]);
    const [row] = await q(
      `SELECT "dispatched_at" IS NOT NULL AS "dispatched", "filters", "filters_hash"
         FROM "exports" WHERE "id" = $1`,
      [first.id],
    );
    assert.equal(row.dispatched, true);
    assert.deepEqual(row.filters, { country: 'Uzbekistan' });
    assert.equal(
      row.filters_hash,
      computeFiltersHash({ country: 'Uzbekistan' }),
    );
  });

  test('same key, different filters: 409 and nothing published', async () => {
    const key = randomUUID();
    await service.createExport(USER, key, dto('A'));
    publisher.published = [];
    await assert.rejects(
      service.createExport(USER, key, dto('B')),
      ConflictException,
    );
    assert.deepEqual(publisher.published, []);
  });

  test('keys are scoped per user; requests without a key never conflict', async () => {
    const key = randomUUID();
    const mine = await service.createExport(USER, key, dto());
    const theirs = await service.createExport(OTHER_USER, key, dto());
    assert.notEqual(mine.id, theirs.id);
    const a = await service.createExport(USER, null, dto());
    const b = await service.createExport(USER, null, dto());
    assert.notEqual(a.id, b.id);
  });

  test('concurrent requests with one key: one export, one message', async () => {
    const key = randomUUID();
    const results = await Promise.all(
      Array.from({ length: 20 }, () => service.createExport(USER, key, dto())),
    );
    assert.equal(new Set(results.map((r) => r.id)).size, 1);
    assert.deepEqual(publisher.published, [results[0].id]);
  });

  test('broker unavailable: 503, export stays undispatched, a replay publishes it', async () => {
    const key = randomUUID();
    publisher.failing = true;
    await assert.rejects(
      service.createExport(USER, key, dto()),
      ServiceUnavailableException,
    );
    const [row] = await q(
      `SELECT "id", "status", "dispatched_at" FROM "exports"
        WHERE "user_id" = $1 AND "idempotency_key" = $2`,
      [USER, key],
    );
    assert.equal(row.status, 'Pending');
    assert.equal(row.dispatched_at, null);

    publisher.failing = false;
    const replay = await service.createExport(USER, key, dto());
    assert.equal(replay.id, row.id);
    assert.deepEqual(publisher.published, [row.id]);
  });
});

describe('HTTP API', () => {
  test('POST /exports: 202 with id and status', async () => {
    const response = await http('POST', '/exports', {
      headers: { 'Idempotency-Key': randomUUID() },
      body: { filters: { country: 'Uzbekistan', createdAtFrom: '2026-01-01' } },
    });
    assert.equal(response.status, 202);
    const body = await response.json();
    assert.deepEqual(Object.keys(body).sort(), ['id', 'status']);
    assert.equal(body.status, 'Pending');
  });

  test('POST /exports: request validation', async () => {
    const cases = [
      [{ userId: null, body: { filters: {} } }, 401],
      [{ userId: 'not-a-uuid', body: { filters: {} } }, 400],
      [{ body: {} }, 400],
      [{ body: { filters: {}, extra: 1 } }, 400],
      [{ body: { filters: { bogus: 'x' } } }, 400],
      [{ body: { filters: { country: 5 } } }, 400],
      [{ body: { filters: { country: 'x'.repeat(101) } } }, 400],
      [{ body: { filters: { firstName: 5 } } }, 400],
      [{ body: { filters: { firstName: 'x'.repeat(101) } } }, 400],
      [{ body: { filters: { firstName: '   ' } } }, 400],
      [{ body: { filters: { lastName: 5 } } }, 400],
      [{ body: { filters: { lastName: 'x'.repeat(101) } } }, 400],
      [{ body: { filters: { lastName: '' } } }, 400],
      [{ body: { filters: { createdAtFrom: '2026-1-1' } } }, 400],
      [{ body: { filters: { createdAtFrom: '2026-02-30' } } }, 400],
      [{ headers: { 'Idempotency-Key': ' ' }, body: { filters: {} } }, 400],
      [
        {
          headers: { 'Idempotency-Key': 'k'.repeat(256) },
          body: { filters: {} },
        },
        400,
      ],
    ];
    for (const [options, status] of cases) {
      const response = await http('POST', '/exports', options);
      assert.equal(response.status, status, JSON.stringify(options));
    }
    assert.deepEqual(publisher.published, []);
  });

  test('POST /exports: a repeated Idempotency-Key header is rejected', async () => {
    // fetch joins repeated headers, so send two through a raw request.
    const { request } = await import('node:http');
    const url = new URL(`${baseUrl}/exports`);
    const status = await new Promise((resolve, reject) => {
      const req = request(
        {
          host: url.hostname,
          port: url.port,
          path: url.pathname,
          method: 'POST',
          headers: [
            'X-User-Id',
            USER,
            'Content-Type',
            'application/json',
            'Idempotency-Key',
            'a',
            'Idempotency-Key',
            'b',
          ],
        },
        (res) => {
          res.resume();
          resolve(res.statusCode);
        },
      );
      req.on('error', reject);
      req.end(JSON.stringify({ filters: {} }));
    });
    assert.equal(status, 400);
  });

  test('GET /exports/:id: owner only; another user gets the same 404 as a missing id', async () => {
    const { id } = await service.createExport(USER, null, {
      filters: {},
    });
    const own = await http('GET', `/exports/${id.toUpperCase()}`);
    assert.equal(own.status, 200);
    const body = await own.json();
    assert.equal(body.id, id);
    assert.equal(body.status, 'Pending');
    assert.equal(body.processedRecords, null);
    for (const key of ['userId', 'filters', 'fileKey', 'idempotencyKey']) {
      assert.ok(!(key in body), `${key} must not be exposed`);
    }

    const other = await http('GET', `/exports/${id}`, { userId: OTHER_USER });
    const missing = await http('GET', `/exports/${randomUUID()}`);
    assert.equal(other.status, 404);
    assert.equal(missing.status, 404);
    assert.deepEqual(await other.json(), await missing.json());
    assert.equal((await http('GET', '/exports/nope')).status, 400);
  });

  test('GET /exports/:id/download: streams the file with safe headers', async () => {
    const id = randomUUID();
    const content = 'id,first_name\r\nx,y\r\n';
    await q(
      `INSERT INTO "exports" ("id", "user_id", "filters", "filters_hash", "status",
                              "file_key", "attempts", "completed_at", "expires_at")
       VALUES ($1, $2, '{}', $3, 'Completed', $4, 1, now(), now() + interval '24 hours')`,
      [id, USER, 'a'.repeat(64), `${id}.csv`],
    );
    await writeFile(join(filesDir, `${id}.csv`), content);

    const response = await http('GET', `/exports/${id}/download`);
    assert.equal(response.status, 200);
    assert.equal(
      response.headers.get('content-type'),
      'text/csv; charset=utf-8',
    );
    assert.equal(
      response.headers.get('content-disposition'),
      `attachment; filename="export-${id}.csv"`,
    );
    assert.equal(response.headers.get('cache-control'), 'private, no-store');
    assert.equal(
      response.headers.get('content-length'),
      String(content.length),
    );
    assert.equal(await response.text(), content);

    const other = await http('GET', `/exports/${id}/download`, {
      userId: OTHER_USER,
    });
    assert.equal(other.status, 404);
  });

  test('GET /exports/:id/download: 409 while not ready', async () => {
    const { id } = await service.createExport(USER, null, { filters: {} });
    assert.equal((await http('GET', `/exports/${id}/download`)).status, 409);
  });
});

describe('firstName / lastName filters', () => {
  // Each test inserts its own customers under a unique country, so rows of
  // other tests never match.
  async function insertCustomers(country, rows) {
    for (const [firstName, lastName, createdAt] of rows) {
      await q(
        `INSERT INTO "customers" ("first_name", "last_name", "email", "country", "created_at")
         VALUES ($1, $2, $3, $4, $5)`,
        [
          firstName,
          lastName,
          `${randomUUID()}@example.com`,
          country,
          createdAt,
        ],
      );
    }
  }

  /** "First Last" of every customer matching the filters, in export order. */
  async function names(filters) {
    const result = [];
    for await (const batch of customersService.readBatchesByFilters(
      filters,
      2,
    )) {
      result.push(...batch.map((c) => `${c.firstName} ${c.lastName}`));
    }
    return result;
  }

  let country;
  beforeEach(async () => {
    country = `Names-${randomUUID()}`;
    await insertCustomers(country, [
      ['John', 'Smith', '2026-01-01T00:00:00Z'],
      ['JOHN', 'Brown', '2026-02-01T00:00:00Z'],
      ['Johnny', 'Smithson', '2026-03-01T00:00:00Z'],
      ['Ann', 'Johnson', '2026-04-01T00:00:00Z'],
      ['Mary', 'SMITH', '2026-05-01T00:00:00Z'],
      ['Bob_1', 'O%Neil', '2026-06-01T00:00:00Z'],
      ['Bobx1', 'OxNeil', '2026-07-01T00:00:00Z'],
    ]);
  });

  test('firstName: case-insensitive partial match', async () => {
    assert.deepEqual(await names({ country, firstName: 'john' }), [
      'John Smith',
      'JOHN Brown',
      'Johnny Smithson',
    ]);
    assert.deepEqual(await names({ country, firstName: 'OHNN' }), [
      'Johnny Smithson',
    ]);
  });

  test('lastName: case-insensitive partial match', async () => {
    assert.deepEqual(await names({ country, lastName: 'smith' }), [
      'John Smith',
      'Johnny Smithson',
      'Mary SMITH',
    ]);
    assert.deepEqual(await names({ country, lastName: 'SON' }), [
      'Johnny Smithson',
      'Ann Johnson',
    ]);
  });

  test('both filters together: a customer must match both', async () => {
    assert.deepEqual(
      await names({ country, firstName: 'john', lastName: 'smith' }),
      ['John Smith', 'Johnny Smithson'],
    );
    assert.deepEqual(
      await names({ country, firstName: 'mary', lastName: 'brown' }),
      [],
    );
  });

  test('combined with the date filters', async () => {
    assert.deepEqual(
      await names({
        country,
        firstName: 'JoHn',
        createdAtFrom: '2026-02-01',
        createdAtTo: '2026-03-01',
      }),
      ['JOHN Brown', 'Johnny Smithson'],
    );
    assert.deepEqual(
      await names({ country, lastName: 'smith', createdAtFrom: '2026-04-01' }),
      ['Mary SMITH'],
    );
  });

  test('combined with country: other countries never match', async () => {
    assert.deepEqual(
      await names({ country: `${country}-other`, firstName: 'john' }),
      [],
    );
  });

  test('%, _ and \\ in a value match literally', async () => {
    assert.deepEqual(await names({ country, firstName: 'b_1' }), [
      'Bob_1 O%Neil',
    ]);
    assert.deepEqual(await names({ country, lastName: 'o%n' }), [
      'Bob_1 O%Neil',
    ]);
    assert.deepEqual(await names({ country, firstName: '\\' }), []);
  });

  test('omitted name filters: the export is unchanged', async () => {
    assert.equal((await names({ country })).length, 7);
  });

  test('normalization: trimmed, case kept, null and absent dropped', () => {
    assert.deepEqual(
      normalizeExportFilters({
        firstName: '  John ',
        lastName: ' SMITH',
        country: null,
      }),
      { firstName: 'John', lastName: 'SMITH' },
    );
    assert.deepEqual(
      normalizeExportFilters({ firstName: null, lastName: undefined }),
      {},
    );
    assert.equal(
      computeFiltersHash(normalizeExportFilters({ firstName: null })),
      computeFiltersHash(normalizeExportFilters({})),
    );
    assert.notEqual(
      computeFiltersHash({ firstName: 'john' }),
      computeFiltersHash({ lastName: 'john' }),
    );
  });

  test('blank names are rejected, like a blank country', () => {
    for (const input of [
      { firstName: '' },
      { firstName: '   ' },
      { lastName: '' },
      { lastName: '\t' },
    ]) {
      assert.throws(
        () => normalizeExportFilters(input),
        InvalidCustomerFiltersError,
        JSON.stringify(input),
      );
      assert.throws(
        () => toCustomerCriteria(input),
        InvalidCustomerFiltersError,
        JSON.stringify(input),
      );
    }
  });

  test('stored and read back by the Worker with the original values', async () => {
    const { id } = await service.createExport(USER, randomUUID(), {
      filters: { country, firstName: ' JOHN ', lastName: 'Smith' },
    });
    const [row] = await q(`SELECT "filters" FROM "exports" WHERE "id" = $1`, [
      id,
    ]);
    assert.deepEqual(row.filters, {
      country,
      firstName: 'JOHN',
      lastName: 'Smith',
    });
    const stored = parseStoredFilters(row.filters);
    assert.deepEqual(await names(stored), ['John Smith', 'Johnny Smithson']);
  });

  test('POST /exports accepts firstName and lastName', async () => {
    const response = await http('POST', '/exports', {
      body: {
        filters: {
          country: 'Uzbekistan',
          firstName: 'john',
          lastName: 'smith',
          createdAtFrom: '2026-01-01',
        },
      },
    });
    assert.equal(response.status, 202);
    const { id } = await response.json();
    const [row] = await q(`SELECT "filters" FROM "exports" WHERE "id" = $1`, [
      id,
    ]);
    assert.deepEqual(row.filters, {
      country: 'Uzbekistan',
      firstName: 'john',
      lastName: 'smith',
      createdAtFrom: '2026-01-01',
    });
  });
});
