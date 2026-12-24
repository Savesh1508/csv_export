// Phase 11 integration tests: retry policy, failure classification, retry
// queues and the dead-letter queue.
//
// Runs against the compiled application (dist/), a real PostgreSQL server
// (throw-away database EXPORT_RETRY_TEST_DATABASE, default
// csv_export_p11_test, dropped and re-created with the migrations) and the
// real RabbitMQ broker of docker-compose.yml, in its own virtual host
// RABBITMQ_TEST_VHOST (default p11_test), created and deleted through the
// management HTTP API (RABBITMQ_MANAGEMENT_PORT, RABBITMQ_USER /
// RABBITMQ_PASSWORD from .env). Export files go to a temporary directory.
//
// Retry delays are short (300 ms doubling to 600 ms) and measured on the
// real broker (TTL of the quorum retry queues).
//
//   npm run test:e2e
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { mkdtemp, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { after, before, beforeEach, describe, test } from 'node:test';
import { ConsoleLogger, Logger } from '@nestjs/common';
import { connect } from 'amqplib';
import pg from 'pg';
import 'reflect-metadata';
import { DataSource, QueryFailedError } from 'typeorm';

if (existsSync('.env')) {
  process.loadEnvFile('.env');
}

const dist = (path) => new URL(`../dist/${path}`, import.meta.url).href;
const { loadDatabaseConfig, loadRabbitMqConfig, loadExportRetryConfig } =
  await import(dist('config/configuration.js'));
const { buildTypeOrmOptions } = await import(
  dist('database/typeorm.config.js')
);
const { Export } = await import(
  dist('modules/exports/entities/export.entity.js')
);
const { Customer } = await import(
  dist('modules/customers/entities/customer.entity.js')
);
const { InvalidCustomerFiltersError } = await import(
  dist('modules/customers/customer-filters.js')
);
const { ExportsRepository } = await import(
  dist('modules/exports/exports.repository.js')
);
const { ExportJobPublisher } = await import(
  dist('modules/exports/messaging/export-job.publisher.js')
);
const { RabbitMqConnection } = await import(
  dist('infrastructure/rabbitmq/rabbitmq.connection.js')
);
const { RabbitMqPublishError } = await import(
  dist('infrastructure/rabbitmq/rabbitmq.errors.js')
);
const topology = await import(
  dist('infrastructure/rabbitmq/rabbitmq.topology.js')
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
const { ExportProcessor, attemptsExhaustedMessage, INTERNAL_ERROR_MESSAGE } =
  await import(dist('workers/export-worker/export-processor.service.js'));
const { ExportJobConsumer } = await import(
  dist('workers/export-worker/export-job.consumer.js')
);
const { ExportJobRetryPublisher } = await import(
  dist('workers/export-worker/export-job-retry.publisher.js')
);
const { retryDelayMs, retryDelaysMs, canRetryAttempt, canRetryClaim } =
  await import(dist('workers/export-worker/export-retry.policy.js'));
const { classifyExportFailure, ExportInterruptedError, ExportProcessingError } =
  await import(dist('workers/export-worker/export-failure.classifier.js'));

Logger.overrideLogger(
  process.env.TEST_LOGS === 'true'
    ? new ConsoleLogger({ logLevels: ['log', 'error', 'warn', 'debug'] })
    : false,
);

const TEST_DATABASE =
  process.env.EXPORT_RETRY_TEST_DATABASE || 'csv_export_p11_test';
const TEST_VHOST = process.env.RABBITMQ_TEST_VHOST || 'p11_test';
const USER = '11111111-1111-4111-8111-111111111111';
const RETRY = { maxAttempts: 3, baseDelayMs: 300, maxDelayMs: 600 };
const INVALID_FILTERS_MESSAGE = 'The export filters are invalid.';

const baseDatabaseConfig = loadDatabaseConfig();
const databaseConfig = { ...baseDatabaseConfig, name: TEST_DATABASE };
const appRabbitConfig = loadRabbitMqConfig();
const rabbitConfig = {
  ...appRabbitConfig,
  vhost: TEST_VHOST,
  prefetch: 1,
  publishTimeoutMs: 2_000,
  shutdownTimeoutMs: 1_000,
};
const managementUrl = `http://${appRabbitConfig.host}:${process.env.RABBITMQ_MANAGEMENT_PORT || '15672'}/api`;
const managementAuth = `Basic ${Buffer.from(
  `${appRabbitConfig.user}:${appRabbitConfig.password}`,
).toString('base64')}`;

let dataSource;
let repository;
let customersService;
let filesDir;
let files;
let inspector; // raw amqplib connection to the test vhost
let inspectChannel;
let apiConnection; // the API side: publishes export jobs
let jobPublisher;
const workers = new Set();

/** Faults injected into the customer reader, by export filter country. */
const readerFaults = new Map();
/** Times (ms) at which the CSV reader was opened, by country (one per attempt). */
const readerCalls = new Map();

function configService(values) {
  return { getOrThrow: (key) => values[key], get: (key) => values[key] };
}

function pgError(code, message = `pg error ${code}`) {
  return Object.assign(new Error(message), { code });
}

function systemError(code) {
  return Object.assign(new Error(`${code}: injected`), { code });
}

/**
 * The real CustomersService, with injected failures: the first entries of
 * readerFaults.get(country) are thrown by the attempts, in order (null = no
 * failure); 'slow' streams empty batches until the run is aborted.
 */
const faultyCustomers = {
  readBatchesByFilters(filters, batchSize) {
    const country = filters.country;
    if (!readerCalls.has(country)) {
      readerCalls.set(country, []);
    }
    readerCalls.get(country).push(Date.now());
    const plan = readerFaults.get(country);
    const fault = plan !== undefined && plan.length > 0 ? plan.shift() : null;
    if (fault === 'slow') {
      return (async function* slow() {
        for (;;) {
          await sleep(50);
          yield [];
        }
      })();
    }
    if (fault !== null) {
      // Fails when the pipeline reads the first batch, like a failed query.
      return (async function* failing() {
        if (fault !== undefined) {
          throw fault;
        }
        yield [];
      })();
    }
    return customersService.readBatchesByFilters(filters, batchSize);
  },
};

/** ExportsRepository whose methods can be made to fail (by export id). */
function faultyRepository(faults) {
  const wrapper = Object.create(repository);
  for (const method of [
    'claimForProcessing',
    'markFailed',
    'markRetryPending',
    'findJobStateById',
  ]) {
    wrapper[method] = async (...args) => {
      const id = typeof args[0] === 'string' ? args[0] : args[0].id;
      const plan = faults[method]?.get(id);
      if (plan !== undefined && plan > 0) {
        faults[method].set(id, plan - 1);
        throw pgError('57P03', 'the database system is starting up');
      }
      return repository[method](...args);
    };
  }
  return wrapper;
}

/**
 * A complete worker: RabbitMqConnection + ExportJobRetryPublisher +
 * ExportJobConsumer + ExportProcessor, as wired by ExportWorkerModule.
 */
async function startWorker({
  retry = RETRY,
  repositoryFaults = {},
  publisherFaults = { retry: 0, deadLetter: 0 },
  rabbit = rabbitConfig,
} = {}) {
  const values = {
    rabbitmq: rabbit,
    exportWorker: { batchSize: 2 },
    exportRetry: retry,
  };
  const connection = new RabbitMqConnection(configService(values));
  const realPublisher = new ExportJobRetryPublisher(
    connection,
    configService(values),
  );
  const published = [];
  const deliveries = [];
  const publisher = {
    publishRetry: async (message, info) => {
      if (publisherFaults.retry > 0) {
        publisherFaults.retry--;
        published.push(['retry-failed', info]);
        throw new RabbitMqPublishError('injected: no confirm');
      }
      await realPublisher.publishRetry(message, info);
      published.push(['retry', info]);
    },
    publishDeadLetter: async (message, deadLetter) => {
      if (publisherFaults.deadLetter > 0) {
        publisherFaults.deadLetter--;
        published.push(['dead-letter-failed', deadLetter]);
        throw new RabbitMqPublishError('injected: no confirm');
      }
      await realPublisher.publishDeadLetter(message, deadLetter);
      published.push(['dead-letter', deadLetter]);
    },
  };
  const processor = new ExportProcessor(
    faultyRepository(repositoryFaults),
    faultyCustomers,
    files,
    configService(values),
  );
  const consumer = new ExportJobConsumer(
    connection,
    processor,
    publisher,
    configService(values),
  );
  const handle = consumer.handle.bind(consumer);
  consumer.handle = async (message, signal) => {
    const delivery = {
      messageId: message.properties.messageId,
      redelivered: message.fields.redelivered,
      headers: message.properties.headers ?? {},
      settlement: null,
    };
    deliveries.push(delivery);
    delivery.settlement = await handle(message, signal);
    return delivery.settlement;
  };
  realPublisher.onModuleInit();
  consumer.onModuleInit();
  await connection.onApplicationBootstrap();
  assert.ok(connection.isConnected(), 'worker connected to RabbitMQ');
  const worker = {
    connection,
    published,
    deliveries,
    async stop() {
      if (!workers.delete(worker)) {
        return;
      }
      await connection.beforeApplicationShutdown();
      await connection.onApplicationShutdown();
    },
  };
  workers.add(worker);
  return worker;
}

async function stopWorkers() {
  await Promise.all([...workers].map((worker) => worker.stop()));
}

async function management(method, path, body) {
  const response = await fetch(`${managementUrl}${path}`, {
    method,
    headers: {
      authorization: managementAuth,
      'content-type': 'application/json',
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!response.ok && !(method === 'DELETE' && response.status === 404)) {
    throw new Error(`${method} ${path}: HTTP ${response.status}`);
  }
  const text = await response.text();
  return text === '' ? null : JSON.parse(text);
}

const vhostPath = encodeURIComponent(TEST_VHOST);

async function queueInfo(name) {
  return management('GET', `/queues/${vhostPath}/${encodeURIComponent(name)}`);
}

async function adminQuery(sql) {
  const client = new pg.Client({
    host: baseDatabaseConfig.host,
    port: baseDatabaseConfig.port,
    user: baseDatabaseConfig.user,
    password: baseDatabaseConfig.password,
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

/** A dispatched Pending export with its own filter country. */
async function insertExport({
  status = 'Pending',
  attempts = status === 'Pending' ? 0 : 1,
  filters,
  errorMessage = null,
} = {}) {
  const id = randomUUID();
  const country = `T-${id}`;
  const completed = status === 'Completed' || status === 'Expired';
  await q(
    `INSERT INTO "exports" ("id", "user_id", "filters", "filters_hash", "status",
                            "attempts", "error_message", "dispatched_at",
                            "file_key", "total_records", "processed_records",
                            "completed_at", "expires_at")
     VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7, now(),
             CASE WHEN $8 THEN $9 END,
             CASE WHEN $8 THEN 0 END, CASE WHEN $8 THEN 0 END,
             CASE WHEN $8 THEN now() END,
             CASE WHEN $8 THEN now() + interval '24 hours' END)`,
    [
      id,
      USER,
      filters ?? JSON.stringify({ country }),
      'a'.repeat(64),
      status,
      attempts,
      errorMessage,
      completed,
      `${id}.csv`,
    ],
  );
  return { id, country };
}

async function exportRow(id) {
  const [row] = await q(
    `SELECT "status", "attempts", "error_message", "file_key",
            "processed_records", "updated_at", "started_at"
       FROM "exports" WHERE "id" = $1`,
    [id],
  );
  return row;
}

async function waitFor(check, { timeoutMs = 10_000, what = 'condition' } = {}) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check();
    if (value) {
      return value;
    }
    if (Date.now() > deadline) {
      throw new Error(`Timed out waiting for ${what}.`);
    }
    await sleep(20);
  }
}

function waitForStatus(id, status, options = {}) {
  return waitFor(
    async () => {
      const row = await exportRow(id);
      return row?.status === status ? row : null;
    },
    { what: `export ${id} to be ${status}`, ...options },
  );
}

/** Takes every message currently in the dead-letter queue. */
async function drainDeadLetters() {
  const messages = [];
  for (;;) {
    const message = await inspectChannel.get(
      topology.EXPORT_DEAD_LETTER_QUEUE,
      {
        noAck: true,
      },
    );
    if (message === false) {
      return messages;
    }
    messages.push(message);
  }
}

async function waitForDeadLetters(count, timeoutMs = 10_000) {
  const collected = [];
  await waitFor(
    async () => {
      collected.push(...(await drainDeadLetters()));
      return collected.length >= count;
    },
    { timeoutMs, what: `${count} dead letter(s)` },
  );
  return collected;
}

/**
 * Waits until the job and retry queues hold no ready message and every
 * delivery of the running workers has been settled. (The management API's
 * unacknowledged counts are sampled every few seconds, so they are not
 * used.)
 */
async function waitForIdleQueues(timeoutMs = 10_000) {
  const names = [
    topology.EXPORT_JOBS_QUEUE,
    ...retryDelaysMs(RETRY).map(topology.retryQueueName),
  ];
  let quietSince = null;
  await waitFor(
    async () => {
      let idle = [...workers].every((worker) =>
        worker.deliveries.every((d) => d.settlement !== null),
      );
      for (const name of names) {
        const { messageCount } = await inspectChannel.checkQueue(name);
        idle &&= messageCount === 0;
      }
      if (!idle) {
        quietSince = null;
        return false;
      }
      quietSince ??= Date.now();
      // Stay idle for a moment: a requeued message is ready again at once.
      return Date.now() - quietSince >= 150;
    },
    { timeoutMs, what: 'idle queues' },
  );
}

async function connectionNames() {
  const connections = await management(
    'GET',
    `/vhosts/${vhostPath}/connections`,
  );
  return new Set(connections.map((connection) => connection.name));
}

async function purgeQueues() {
  const names = [
    topology.EXPORT_JOBS_QUEUE,
    topology.EXPORT_DEAD_LETTER_QUEUE,
    ...retryDelaysMs(RETRY).map(topology.retryQueueName),
  ];
  for (const name of names) {
    await inspectChannel.purgeQueue(name).catch(() => undefined);
  }
}

function header(message, name) {
  return message.properties.headers?.[name];
}

before(async () => {
  assert.notEqual(
    TEST_VHOST,
    appRabbitConfig.vhost,
    'the test vhost must not be the application vhost',
  );
  await adminQuery(`DROP DATABASE IF EXISTS "${TEST_DATABASE}" WITH (FORCE)`);
  await adminQuery(`CREATE DATABASE "${TEST_DATABASE}"`);
  dataSource = new DataSource(buildTypeOrmOptions(databaseConfig));
  await dataSource.initialize();
  await dataSource.runMigrations();
  repository = new ExportsRepository(dataSource.getRepository(Export));
  customersService = new CustomersService(
    new CustomersRepository(dataSource.getRepository(Customer)),
  );
  filesDir = await mkdtemp(join(tmpdir(), 'p11-exports-'));
  files = new LocalExportFiles(
    configService({ exportFiles: { dir: filesDir } }),
  );

  await management('DELETE', `/vhosts/${vhostPath}`);
  await management('PUT', `/vhosts/${vhostPath}`, {});
  await management(
    'PUT',
    `/permissions/${vhostPath}/${encodeURIComponent(appRabbitConfig.user)}`,
    { configure: '.*', write: '.*', read: '.*' },
  );
  inspector = await connect({
    hostname: rabbitConfig.host,
    port: rabbitConfig.port,
    username: rabbitConfig.user,
    password: rabbitConfig.password,
    vhost: TEST_VHOST,
  });
  inspectChannel = await inspector.createChannel();

  apiConnection = new RabbitMqConnection(
    configService({ rabbitmq: rabbitConfig }),
  );
  await apiConnection.onApplicationBootstrap();
  jobPublisher = new ExportJobPublisher(apiConnection);
});

after(async () => {
  await stopWorkers();
  if (apiConnection !== undefined) {
    await apiConnection.beforeApplicationShutdown();
    await apiConnection.onApplicationShutdown();
  }
  await inspector?.close().catch(() => undefined);
  await management('DELETE', `/vhosts/${vhostPath}`).catch(() => undefined);
  await dataSource?.destroy();
  if (filesDir !== undefined) {
    await rm(filesDir, { recursive: true, force: true });
  }
  if (process.env.EXPORT_TEST_KEEP_DATABASE !== 'true') {
    await adminQuery(`DROP DATABASE IF EXISTS "${TEST_DATABASE}" WITH (FORCE)`);
  }
});

// ---------------------------------------------------------------------------

describe('retry policy', () => {
  test('first delay, exponential progression and cap', () => {
    const config = { maxAttempts: 10, baseDelayMs: 5_000, maxDelayMs: 60_000 };
    assert.deepEqual(
      [1, 2, 3, 4, 5, 6, 9].map((retry) => retryDelayMs(retry, config)),
      [5_000, 10_000, 20_000, 40_000, 60_000, 60_000, 60_000],
    );
    assert.throws(() => retryDelayMs(0, config), RangeError);
    assert.throws(() => retryDelayMs(1.5, config), RangeError);
  });

  test('retry queue delays: one per distinct delay, none without retries', () => {
    assert.deepEqual(
      retryDelaysMs({ maxAttempts: 3, baseDelayMs: 5_000, maxDelayMs: 60_000 }),
      [5_000, 10_000],
    );
    assert.deepEqual(
      retryDelaysMs({
        maxAttempts: 10,
        baseDelayMs: 5_000,
        maxDelayMs: 60_000,
      }),
      [5_000, 10_000, 20_000, 40_000, 60_000],
    );
    assert.deepEqual(
      retryDelaysMs({ maxAttempts: 4, baseDelayMs: 1_000, maxDelayMs: 1_000 }),
      [1_000],
    );
    assert.deepEqual(
      retryDelaysMs({ maxAttempts: 1, baseDelayMs: 1_000, maxDelayMs: 1_000 }),
      [],
    );
  });

  test('maximum attempts and claim retries are enforced', () => {
    const config = { maxAttempts: 3, baseDelayMs: 1, maxDelayMs: 1 };
    assert.deepEqual(
      [1, 2, 3, 4].map((attempt) => canRetryAttempt(attempt, config)),
      [true, true, false, false],
    );
    // Claim retries: the first delivery plus at most maxAttempts - 1 retries.
    assert.deepEqual(
      [0, 1, 2].map((retries) => canRetryClaim(retries, config)),
      [true, true, false],
    );
    const once = { maxAttempts: 1, baseDelayMs: 1, maxDelayMs: 1 };
    assert.equal(canRetryAttempt(1, once), false);
    assert.equal(canRetryClaim(0, once), false);
  });

  test('configuration: defaults, explicit values, fail-fast validation', () => {
    const names = [
      'EXPORT_MAX_ATTEMPTS',
      'EXPORT_RETRY_BASE_DELAY_MS',
      'EXPORT_RETRY_MAX_DELAY_MS',
    ];
    const saved = Object.fromEntries(names.map((n) => [n, process.env[n]]));
    const set = (values) => {
      for (const name of names) {
        if (values[name] === undefined) {
          delete process.env[name];
        } else {
          process.env[name] = values[name];
        }
      }
    };
    try {
      set({});
      assert.deepEqual(loadExportRetryConfig(), {
        maxAttempts: 3,
        baseDelayMs: 5_000,
        maxDelayMs: 60_000,
      });
      set({
        EXPORT_MAX_ATTEMPTS: '5',
        EXPORT_RETRY_BASE_DELAY_MS: '1000',
        EXPORT_RETRY_MAX_DELAY_MS: '1000',
      });
      assert.deepEqual(loadExportRetryConfig(), {
        maxAttempts: 5,
        baseDelayMs: 1_000,
        maxDelayMs: 1_000,
      });
      for (const [values, pattern] of [
        [{ EXPORT_MAX_ATTEMPTS: '0' }, /EXPORT_MAX_ATTEMPTS/],
        [{ EXPORT_MAX_ATTEMPTS: '11' }, /EXPORT_MAX_ATTEMPTS/],
        [{ EXPORT_MAX_ATTEMPTS: '2.5' }, /EXPORT_MAX_ATTEMPTS/],
        [{ EXPORT_MAX_ATTEMPTS: 'three' }, /EXPORT_MAX_ATTEMPTS/],
        [{ EXPORT_MAX_ATTEMPTS: '-1' }, /EXPORT_MAX_ATTEMPTS/],
        [{ EXPORT_RETRY_BASE_DELAY_MS: '0' }, /EXPORT_RETRY_BASE_DELAY_MS/],
        [{ EXPORT_RETRY_BASE_DELAY_MS: '99' }, /EXPORT_RETRY_BASE_DELAY_MS/],
        [{ EXPORT_RETRY_BASE_DELAY_MS: '1e3x' }, /EXPORT_RETRY_BASE_DELAY_MS/],
        [{ EXPORT_RETRY_MAX_DELAY_MS: '-5' }, /EXPORT_RETRY_MAX_DELAY_MS/],
        [{ EXPORT_RETRY_MAX_DELAY_MS: '3600001' }, /EXPORT_RETRY_MAX_DELAY_MS/],
        [
          {
            EXPORT_RETRY_BASE_DELAY_MS: '10000',
            EXPORT_RETRY_MAX_DELAY_MS: '5000',
          },
          /EXPORT_RETRY_MAX_DELAY_MS "5000".*not smaller than EXPORT_RETRY_BASE_DELAY_MS \(10000\)/,
        ],
      ]) {
        set(values);
        assert.throws(() => loadExportRetryConfig(), pattern);
      }
    } finally {
      set(saved);
    }
  });
});

describe('failure classification', () => {
  const transient = (error, reason) =>
    assert.deepEqual(classifyExportFailure(error), {
      category: 'transient',
      reason,
    });

  test('temporary PostgreSQL, network and file-system errors are transient', () => {
    transient(pgError('08006'), 'pg-08006');
    transient(pgError('08001'), 'pg-08001');
    transient(pgError('57P01'), 'pg-57P01');
    transient(pgError('57P03'), 'pg-57P03');
    transient(pgError('53300'), 'pg-53300');
    transient(pgError('40001'), 'pg-40001');
    transient(pgError('40P01'), 'pg-40P01');
    transient(pgError('57014'), 'pg-57014');
    transient(new Error('Connection terminated unexpectedly'), 'pg-connection');
    transient(
      new Error('timeout exceeded when trying to connect'),
      'pg-connection',
    );
    transient(systemError('ECONNREFUSED'), 'net-ECONNREFUSED');
    transient(systemError('ECONNRESET'), 'net-ECONNRESET');
    transient(systemError('ETIMEDOUT'), 'net-ETIMEDOUT');
    transient(systemError('EBUSY'), 'fs-EBUSY');
    transient(systemError('EMFILE'), 'fs-EMFILE');
    transient(systemError('ENOSPC'), 'fs-ENOSPC');
    transient(systemError('EIO'), 'fs-EIO');
  });

  test('wrapped errors: TypeORM driverError, cause chain, AggregateError', () => {
    const queryFailed = new QueryFailedError(
      'SELECT 1',
      [],
      pgError('57P01', 'terminating connection due to administrator command'),
    );
    transient(queryFailed, 'pg-57P01');
    transient(
      new Error('outer', {
        cause: new Error('mid', { cause: pgError('08006') }),
      }),
      'pg-08006',
    );
    const aggregate = new AggregateError(
      [systemError('ECONNREFUSED'), systemError('ECONNREFUSED')],
      'connect failed',
    );
    transient(aggregate, 'net-ECONNREFUSED');
    // A cycle in the cause chain does not hang the classifier.
    const a = new Error('a');
    const b = new Error('b', { cause: a });
    a.cause = b;
    assert.equal(classifyExportFailure(a).category, 'unclassified');
  });

  test('shutdown interruption is transient', () => {
    transient(new ExportInterruptedError('interrupted'), 'interrupted');
    transient(
      new ExportInterruptedError('interrupted', { cause: new Error('abort') }),
      'interrupted',
    );
  });

  test('known non-recoverable errors are permanent, even wrapping a transient one', () => {
    assert.deepEqual(
      classifyExportFailure(
        new ExportProcessingError(INVALID_FILTERS_MESSAGE, {
          reason: 'invalid-filters',
        }),
      ),
      { category: 'permanent', reason: 'invalid-filters' },
    );
    assert.deepEqual(
      classifyExportFailure(new InvalidCustomerFiltersError('bad date')),
      { category: 'permanent', reason: 'invalid-filters' },
    );
    assert.deepEqual(
      classifyExportFailure(
        new ExportProcessingError('x', { cause: pgError('08006') }),
      ),
      { category: 'permanent', reason: 'processing-error' },
    );
  });

  test('unknown errors are unclassified (never retried)', () => {
    for (const error of [
      new Error('Invalid export file key.'),
      new TypeError('x is not a function'),
      pgError('42601'), // syntax error
      pgError('23505'), // unique violation
      pgError('22P02'), // invalid text representation
      systemError('EACCES'),
      systemError('ENOENT'),
      'a string',
      undefined,
    ]) {
      assert.deepEqual(classifyExportFailure(error), {
        category: 'unclassified',
        reason: 'unclassified-error',
      });
    }
  });
});

describe('RabbitMQ topology', () => {
  before(async () => {
    await startWorker();
    await stopWorkers();
  });

  test('exchanges, queues, arguments and bindings', async () => {
    for (const [name, type] of [
      [topology.EXPORTS_EXCHANGE, 'direct'],
      [topology.EXPORTS_RETRY_EXCHANGE, 'direct'],
      [topology.EXPORTS_DEAD_LETTER_EXCHANGE, 'direct'],
    ]) {
      const exchange = await management(
        'GET',
        `/exchanges/${vhostPath}/${encodeURIComponent(name)}`,
      );
      assert.equal(exchange.type, type, name);
      assert.equal(exchange.durable, true, name);
      assert.equal(exchange.auto_delete, false, name);
    }

    const jobs = await queueInfo(topology.EXPORT_JOBS_QUEUE);
    assert.equal(jobs.type, 'classic');
    assert.equal(jobs.durable, true);
    // Unchanged since Phase 05 (no dead-letter exchange on the main queue).
    assert.deepEqual(jobs.arguments, { 'x-queue-type': 'classic' });

    const dead = await queueInfo(topology.EXPORT_DEAD_LETTER_QUEUE);
    assert.equal(dead.type, 'classic');
    assert.equal(dead.durable, true);
    assert.equal(dead.auto_delete, false);
    assert.deepEqual(dead.arguments, { 'x-queue-type': 'classic' });

    assert.deepEqual(retryDelaysMs(RETRY), [300, 600]);
    for (const delay of [300, 600]) {
      const retryQueue = await queueInfo(topology.retryQueueName(delay));
      assert.equal(retryQueue.name, `exports.retry.${delay}ms`);
      assert.equal(retryQueue.type, 'quorum');
      assert.equal(retryQueue.durable, true);
      assert.deepEqual(retryQueue.arguments, {
        'x-queue-type': 'quorum',
        'x-message-ttl': delay,
        'x-dead-letter-exchange': 'exports',
        'x-dead-letter-routing-key': 'export.requested',
        'x-dead-letter-strategy': 'at-least-once',
        'x-overflow': 'reject-publish',
      });
      const { consumerCount } = await inspectChannel.checkQueue(
        topology.retryQueueName(delay),
      );
      assert.equal(consumerCount, 0, 'retry queues are never consumed');
    }

    const bindings = (await management('GET', `/bindings/${vhostPath}`))
      .filter((binding) => binding.source !== '')
      .map((b) => `${b.source} --${b.routing_key}--> ${b.destination}`)
      .sort();
    assert.deepEqual(bindings, [
      'exports --export.requested--> exports.jobs',
      'exports.dlx --export.dead--> exports.dead',
      'exports.retry --retry.300ms--> exports.retry.300ms',
      'exports.retry --retry.600ms--> exports.retry.600ms',
    ]);
  });

  test('declaring again (restart, other instances, API) is idempotent', async () => {
    await startWorker();
    await startWorker();
    await stopWorkers();
    const queues = (await management('GET', `/queues/${vhostPath}`))
      .map((queue) => queue.name)
      .sort();
    assert.deepEqual(queues, [
      'exports.dead',
      'exports.jobs',
      'exports.retry.300ms',
      'exports.retry.600ms',
    ]);
  });
});

describe('retry queues on the real broker', () => {
  beforeEach(async () => {
    await stopWorkers();
    await purgeQueues();
  });

  test('a retry message returns to exports.jobs after its TTL, persistent, export id and metadata preserved', async () => {
    const connection = new RabbitMqConnection(
      configService({ rabbitmq: rabbitConfig }),
    );
    const publisher = new ExportJobRetryPublisher(
      connection,
      configService({ exportRetry: RETRY }),
    );
    publisher.onModuleInit();
    await connection.onApplicationBootstrap();
    try {
      for (const delay of [300, 600]) {
        const exportId = randomUUID();
        const body = Buffer.from(JSON.stringify({ exportId }));
        const original = {
          content: body,
          fields: {
            exchange: 'exports',
            routingKey: 'export.requested',
            redelivered: false,
          },
          properties: {
            messageId: 'original-message',
            contentType: 'application/json',
            type: 'export.requested',
            headers: {},
          },
        };
        const started = Date.now();
        await publisher.publishRetry(original, {
          exportId,
          delayMs: delay,
          reason: 'pg-08006',
          attempt: 1,
          claimRetries: 0,
        });
        // While waiting, the message is in the retry queue, not in jobs.
        const inRetry = await inspectChannel.checkQueue(
          topology.retryQueueName(delay),
        );
        assert.equal(inRetry.messageCount, 1);
        const message = await waitFor(
          async () => {
            const got = await inspectChannel.get(topology.EXPORT_JOBS_QUEUE, {
              noAck: true,
            });
            return got === false ? null : got;
          },
          { what: 'the retried message' },
        );
        const elapsed = Date.now() - started;
        assert.ok(
          elapsed >= delay - 5,
          `returned after ${elapsed} ms (>= ${delay})`,
        );
        assert.ok(elapsed < delay + 2_000, `returned after ${elapsed} ms`);
        assert.equal(message.properties.deliveryMode, 2, 'persistent');
        assert.deepEqual(message.content, body, 'body unchanged');
        assert.equal(JSON.parse(message.content.toString()).exportId, exportId);
        assert.equal(message.properties.contentType, 'application/json');
        assert.equal(header(message, 'x-export-id'), exportId);
        assert.equal(header(message, 'x-export-attempt'), 1);
        assert.equal(header(message, 'x-retry-delay-ms'), delay);
        assert.equal(
          header(message, 'x-original-message-id'),
          'original-message',
        );
        const [death] = header(message, 'x-death');
        assert.equal(death.reason, 'expired');
        assert.equal(death.queue, topology.retryQueueName(delay));
      }
    } finally {
      await connection.beforeApplicationShutdown();
      await connection.onApplicationShutdown();
    }
  });

  test('retry messages waiting while no worker runs are processed after a restart', async () => {
    const { id, country } = await insertExport();
    readerFaults.set(country, [systemError('ECONNRESET')]);
    const first = await startWorker();
    await jobPublisher.publish(id);
    await waitFor(() => first.published.some(([kind]) => kind === 'retry'), {
      what: 'the retry publish',
    });
    await first.stop(); // before the 300 ms TTL ends
    assert.equal((await exportRow(id)).status, 'Pending');
    await sleep(500); // the retry is now back in exports.jobs, unconsumed
    const { messageCount } = await inspectChannel.checkQueue(
      topology.EXPORT_JOBS_QUEUE,
    );
    assert.equal(messageCount, 1);
    await startWorker();
    const row = await waitForStatus(id, 'Completed');
    assert.equal(row.attempts, 2);
    await waitForIdleQueues();
    assert.deepEqual(await drainDeadLetters(), []);
  });
});

describe('worker: retries and dead letters', () => {
  beforeEach(async () => {
    await stopWorkers();
    await purgeQueues();
  });

  test('a successful job is acknowledged; no retry, no dead letter', async () => {
    const worker = await startWorker();
    const { id } = await insertExport();
    await jobPublisher.publish(id);
    const row = await waitForStatus(id, 'Completed');
    assert.equal(row.attempts, 1);
    await waitForIdleQueues();
    assert.deepEqual(worker.published, []);
    assert.deepEqual(
      worker.deliveries.map((d) => d.settlement),
      ['ack'],
    );
    assert.deepEqual(await drainDeadLetters(), []);
  });

  test('a transient failure schedules a delayed retry; the next attempt completes', async () => {
    const worker = await startWorker();
    const { id, country } = await insertExport();
    readerFaults.set(country, [pgError('08006', 'connection failure')]);
    await jobPublisher.publish(id);
    const row = await waitForStatus(id, 'Completed');
    assert.equal(row.attempts, 2, 'two claims, two attempts');
    const [first, second] = readerCalls.get(country);
    assert.ok(
      second - first >= RETRY.baseDelayMs - 5,
      `gap ${second - first} ms`,
    );
    assert.deepEqual(
      worker.published.map(([kind, info]) => [
        kind,
        info.delayMs,
        info.attempt,
      ]),
      [['retry', 300, 1]],
    );
    // The retried delivery carries the attempt that failed.
    assert.equal(worker.deliveries[1].headers['x-export-attempt'], 1);
    assert.deepEqual(
      worker.deliveries.map((d) => d.settlement),
      ['ack', 'ack'],
    );
    await waitForIdleQueues();
    assert.deepEqual(await drainDeadLetters(), []);
  });

  test('maximum attempts: Failed after 3 attempts with exponential delays, dead letter', async () => {
    const worker = await startWorker();
    const { id, country } = await insertExport();
    readerFaults.set(country, [
      systemError('EBUSY'),
      systemError('EBUSY'),
      systemError('EBUSY'),
      null, // would succeed, but no fourth attempt is allowed
    ]);
    await jobPublisher.publish(id);
    const row = await waitForStatus(id, 'Failed');
    assert.equal(row.attempts, 3);
    assert.equal(row.error_message, attemptsExhaustedMessage(3));
    assert.match(
      row.error_message,
      /after 3 attempts because of a temporary error/,
    );
    const calls = readerCalls.get(country);
    assert.equal(calls.length, 3, 'no CSV generation after the last attempt');
    assert.ok(
      calls[1] - calls[0] >= 295,
      `first delay ${calls[1] - calls[0]} ms`,
    );
    assert.ok(
      calls[2] - calls[1] >= 595,
      `second delay ${calls[2] - calls[1]} ms`,
    );

    const [dead] = await waitForDeadLetters(1);
    assert.equal(JSON.parse(dead.content.toString()).exportId, id);
    assert.equal(header(dead, 'x-export-id'), id);
    assert.equal(header(dead, 'x-failure-category'), 'attempts-exhausted');
    assert.equal(header(dead, 'x-failure-reason'), 'fs-EBUSY');
    assert.equal(header(dead, 'x-attempts'), 3);
    assert.equal(header(dead, 'x-dlq-key'), `dlq:${id}:attempt-3`);
    assert.equal(dead.properties.messageId, `dlq:${id}:attempt-3`);
    assert.equal(header(dead, 'x-recovered'), false);
    assert.equal(header(dead, 'x-original-exchange'), 'exports');
    assert.equal(header(dead, 'x-original-routing-key'), 'export.requested');
    assert.ok(!Number.isNaN(Date.parse(header(dead, 'x-failed-at'))));
    assert.equal(dead.properties.deliveryMode, 2);
    assert.equal(header(dead, 'x-death'), undefined, 'x-death not copied');

    await sleep(800); // nothing else happens
    assert.equal((await exportRow(id)).attempts, 3);
    await waitForIdleQueues();
    assert.deepEqual(await drainDeadLetters(), []);
    assert.deepEqual(
      worker.published.map(([kind]) => kind),
      ['retry', 'retry', 'dead-letter'],
    );
  });

  test('a permanent failure is not retried and reaches the dead-letter queue', async () => {
    await startWorker();
    const { id } = await insertExport({ filters: '{"bogus":1}' });
    await jobPublisher.publish(id);
    const row = await waitForStatus(id, 'Failed');
    assert.equal(row.attempts, 1);
    assert.equal(row.error_message, INVALID_FILTERS_MESSAGE);
    const [dead] = await waitForDeadLetters(1);
    assert.equal(header(dead, 'x-failure-category'), 'permanent');
    assert.equal(header(dead, 'x-failure-reason'), 'invalid-filters');
    assert.equal(header(dead, 'x-attempts'), 1);
    await sleep(500);
    assert.equal((await exportRow(id)).attempts, 1, 'never claimed again');
    await waitForIdleQueues();
  });

  test('an unclassified error is not retried (safe default) and reaches the dead-letter queue', async () => {
    await startWorker();
    const { id, country } = await insertExport();
    readerFaults.set(country, [new Error('something nobody expected')]);
    await jobPublisher.publish(id);
    const row = await waitForStatus(id, 'Failed');
    assert.equal(row.attempts, 1);
    assert.equal(row.error_message, INTERNAL_ERROR_MESSAGE);
    assert.doesNotMatch(row.error_message, /nobody expected/);
    const [dead] = await waitForDeadLetters(1);
    assert.equal(header(dead, 'x-failure-category'), 'unclassified');
    assert.equal(header(dead, 'x-failure-reason'), 'unclassified-error');
    const headerText = JSON.stringify(dead.properties.headers);
    assert.doesNotMatch(headerText, /nobody expected|at |\\.ts|\\.js/);
    await waitForIdleQueues();
  });

  test('a malformed message reaches the dead-letter queue with its original bytes', async () => {
    const worker = await startWorker();
    for (const body of [
      Buffer.from('not json at all'),
      Buffer.from('{"exportId":"nope"}'),
      Buffer.from('{"exportId":"4433f732-68e1-4b49-8011-2a634937b2db","x":1}'),
      Buffer.from([0xff, 0xfe, 0x00, 0x01]),
    ]) {
      await apiConnection.publish(
        topology.EXPORTS_EXCHANGE,
        topology.EXPORT_REQUESTED_ROUTING_KEY,
        body,
        { messageId: `bad-${randomUUID()}` },
      );
      const [dead] = await waitForDeadLetters(1);
      assert.deepEqual(dead.content, body, 'bytes preserved');
      assert.equal(header(dead, 'x-failure-category'), 'malformed');
      assert.equal(header(dead, 'x-failure-reason'), 'invalid-message');
      assert.equal(header(dead, 'x-export-id'), undefined);
      assert.match(header(dead, 'x-dlq-key'), /^dlq:malformed:bad-/);
    }
    await waitForIdleQueues();
    assert.ok(worker.deliveries.every((d) => d.settlement === 'ack'));
  });

  test('an unknown export id reaches the dead-letter queue (terminal)', async () => {
    await startWorker();
    const id = randomUUID();
    await jobPublisher.publish(id);
    const [dead] = await waitForDeadLetters(1);
    assert.equal(header(dead, 'x-failure-category'), 'missing');
    assert.equal(header(dead, 'x-export-id'), id);
    assert.equal(header(dead, 'x-dlq-key'), `dlq:${id}:missing`);
    await waitForIdleQueues();
    assert.deepEqual(
      await q(`SELECT 1 FROM "exports" WHERE "id" = $1`, [id]),
      [],
    );
  });

  test('PostgreSQL unavailable at the claim: claim retries, attempts unchanged, then the job is claimed', async () => {
    const faults = { claimForProcessing: new Map() };
    const worker = await startWorker({ repositoryFaults: faults });
    const { id } = await insertExport();
    faults.claimForProcessing.set(id, 2);
    await jobPublisher.publish(id);
    const row = await waitForStatus(id, 'Completed');
    assert.equal(row.attempts, 1, 'failed claims are not attempts');
    assert.deepEqual(
      worker.published.map(([kind, info]) => [
        kind,
        info.claimRetries,
        info.delayMs,
        info.attempt,
      ]),
      [
        ['retry', 1, 300, null],
        ['retry', 2, 600, null],
      ],
    );
    assert.deepEqual(
      worker.deliveries.map((d) => d.headers['x-claim-retries'] ?? 0),
      [0, 1, 2],
    );
    await waitForIdleQueues();
    assert.deepEqual(await drainDeadLetters(), []);
  });

  test('PostgreSQL unavailable at every claim: dead letter after the limit, export left Pending', async () => {
    const faults = { claimForProcessing: new Map() };
    await startWorker({ repositoryFaults: faults });
    const { id } = await insertExport();
    faults.claimForProcessing.set(id, 100);
    await jobPublisher.publish(id);
    const [dead] = await waitForDeadLetters(1);
    assert.equal(header(dead, 'x-failure-category'), 'claim-unavailable');
    assert.equal(header(dead, 'x-failure-reason'), 'pg-57P03');
    assert.equal(header(dead, 'x-claim-retries'), 2);
    assert.equal(header(dead, 'x-export-id'), id);
    assert.equal(JSON.parse(dead.content.toString()).exportId, id);
    const row = await exportRow(id);
    assert.equal(row.status, 'Pending', 'left Pending for the operator');
    assert.equal(row.attempts, 0);
    await waitForIdleQueues();

    // Operator replay of the dead letter (after PostgreSQL is back).
    faults.claimForProcessing.set(id, 0);
    await apiConnection.publish(
      topology.EXPORTS_EXCHANGE,
      topology.EXPORT_REQUESTED_ROUTING_KEY,
      dead.content,
    );
    assert.equal((await waitForStatus(id, 'Completed')).attempts, 1);
  });

  test('outcome cannot be recorded: export stays Processing, a delayed copy is skipped, nothing is lost or looped', async () => {
    const faults = {
      markRetryPending: new Map(),
      markFailed: new Map(),
    };
    const worker = await startWorker({ repositoryFaults: faults });
    const { id, country } = await insertExport();
    readerFaults.set(country, [systemError('ECONNRESET')]);
    faults.markRetryPending.set(id, 1);
    await jobPublisher.publish(id);
    await waitFor(() => worker.deliveries.length === 2, {
      what: 'the delayed copy',
    });
    await waitForIdleQueues();
    const row = await exportRow(id);
    assert.equal(row.status, 'Processing', 'stuck: Phase 12 recovery');
    assert.equal(row.attempts, 1);
    assert.deepEqual(
      worker.published.map(([kind]) => kind),
      ['retry'],
    );
    assert.deepEqual(await drainDeadLetters(), []);
  });
});

describe('duplicates and final states', () => {
  beforeEach(async () => {
    await stopWorkers();
    await purgeQueues();
  });

  test('concurrent duplicate deliveries on two workers: one claim, one attempt', async () => {
    await startWorker();
    await startWorker();
    const { id } = await insertExport();
    await Promise.all([
      jobPublisher.publish(id),
      jobPublisher.publish(id),
      jobPublisher.publish(id),
    ]);
    await waitForStatus(id, 'Completed');
    await waitForIdleQueues();
    assert.equal((await exportRow(id)).attempts, 1);
    assert.deepEqual(await drainDeadLetters(), []);
  });

  test('duplicate retry messages are safe', async () => {
    const worker = await startWorker();
    const { id, country } = await insertExport();
    readerFaults.set(country, [systemError('EBUSY')]);
    await jobPublisher.publish(id);
    await waitForStatus(id, 'Completed');
    // Deliver the same retry message again (e.g. a confirm that timed out
    // but was stored).
    const retryInfo = worker.published[0][1];
    const original = {
      content: Buffer.from(JSON.stringify({ exportId: id })),
      fields: {
        exchange: 'exports',
        routingKey: 'export.requested',
        redelivered: false,
      },
      properties: { messageId: 'm', headers: {} },
    };
    const extra = new ExportJobRetryPublisher(
      apiConnection,
      configService({ exportRetry: RETRY }),
    );
    await extra.publishRetry(original, retryInfo);
    await extra.publishRetry(original, retryInfo);
    await waitFor(() => worker.deliveries.length === 4, { what: 'duplicates' });
    await waitForIdleQueues();
    const row = await exportRow(id);
    assert.equal(row.status, 'Completed');
    assert.equal(row.attempts, 2);
    assert.equal(readerCalls.get(country).length, 2, 'no regeneration');
    assert.deepEqual(await drainDeadLetters(), []);
  });

  test('Completed, Expired and Processing exports are not processed; attempts unchanged', async () => {
    const worker = await startWorker();
    const completed = await insertExport({ status: 'Completed' });
    const expired = await insertExport({ status: 'Expired' });
    const processing = await insertExport({ status: 'Processing' });
    const before = await Promise.all(
      [completed, expired, processing].map(({ id }) => exportRow(id)),
    );
    for (const { id } of [completed, expired, processing]) {
      await jobPublisher.publish(id);
    }
    await waitFor(() => worker.deliveries.length === 3, { what: 'deliveries' });
    await waitForIdleQueues();
    const afterRows = await Promise.all(
      [completed, expired, processing].map(({ id }) => exportRow(id)),
    );
    assert.deepEqual(afterRows, before, 'rows unchanged (updated_at included)');
    for (const { country } of [completed, expired, processing]) {
      assert.equal(readerCalls.get(country), undefined, 'no CSV generated');
    }
    await assert.rejects(stat(join(filesDir, `${completed.id}.csv`)), {
      code: 'ENOENT',
    });
    assert.deepEqual(worker.published, []);
    assert.deepEqual(await drainDeadLetters(), []);
  });

  test('an already Failed export is not restarted: its dead letter is published again (recovery)', async () => {
    const worker = await startWorker();
    const failed = await insertExport({
      status: 'Failed',
      attempts: 3,
      errorMessage: attemptsExhaustedMessage(3),
    });
    const before = await exportRow(failed.id);
    await jobPublisher.publish(failed.id);
    const [dead] = await waitForDeadLetters(1);
    assert.equal(header(dead, 'x-export-id'), failed.id);
    assert.equal(header(dead, 'x-recovered'), true);
    assert.equal(header(dead, 'x-failure-category'), 'attempts-exhausted');
    assert.equal(header(dead, 'x-failure-reason'), 'recovered');
    assert.equal(header(dead, 'x-attempts'), 3);
    // Same key as the dead letter of the failing attempt itself.
    assert.equal(header(dead, 'x-dlq-key'), `dlq:${failed.id}:attempt-3`);
    await waitForIdleQueues();
    assert.deepEqual(await exportRow(failed.id), before, 'row unchanged');
    assert.equal(readerCalls.get(failed.country), undefined, 'no CSV');
    assert.deepEqual(
      worker.deliveries.map((d) => d.settlement),
      ['ack'],
    );
  });
});

describe('acknowledgement only after a confirmed publish', () => {
  beforeEach(async () => {
    await stopWorkers();
    await purgeQueues();
  });

  test('delivery level: no ack before the confirm; requeue when it fails', async () => {
    const rabbit = new RabbitMqConnection(
      configService({ rabbitmq: rabbitConfig }),
    );
    const { id } = await insertExport({ filters: '{"bogus":1}' });
    const { id: retryId, country } = await insertExport();
    readerFaults.set(country, [systemError('EBUSY')]);
    for (const [exportId, expectedKind] of [
      [id, 'deadLetter'],
      [retryId, 'retry'],
    ]) {
      for (const outcome of ['reject', 'resolve']) {
        if (outcome === 'resolve' && exportId === retryId) {
          // The export is Pending again after the failed first round.
          readerFaults.set(country, [systemError('EBUSY')]);
        }
        let release;
        const calls = [];
        const publisher = {
          publishRetry: () =>
            new Promise((resolve, reject) => {
              calls.push('retry');
              release =
                outcome === 'resolve'
                  ? resolve
                  : () => reject(new RabbitMqPublishError('nack'));
            }),
          publishDeadLetter: () =>
            new Promise((resolve, reject) => {
              calls.push('deadLetter');
              release =
                outcome === 'resolve'
                  ? resolve
                  : () => reject(new RabbitMqPublishError('nack'));
            }),
        };
        const values = { exportWorker: { batchSize: 2 }, exportRetry: RETRY };
        const consumer = new ExportJobConsumer(
          { addConsumer() {} },
          new ExportProcessor(
            repository,
            faultyCustomers,
            files,
            configService(values),
          ),
          publisher,
          configService(values),
        );
        const settled = [];
        const channel = {
          ack: () => settled.push('ack'),
          nack: (_m, _all, requeue) => settled.push(`nack requeue=${requeue}`),
        };
        const message = {
          content: Buffer.from(JSON.stringify({ exportId })),
          fields: {
            exchange: 'exports',
            routingKey: 'export.requested',
            redelivered: false,
          },
          properties: { messageId: randomUUID(), headers: {} },
        };
        const delivery = rabbit.handleDelivery(
          channel,
          consumer,
          message,
          new AbortController().signal,
        );
        await waitFor(() => release !== undefined, { what: 'the publish' });
        assert.deepEqual(calls, [expectedKind]);
        await sleep(100);
        assert.deepEqual(settled, [], 'nothing settled before the confirm');
        release();
        await delivery;
        assert.deepEqual(
          settled,
          outcome === 'resolve' ? ['ack'] : ['nack requeue=true'],
        );
      }
    }
    // Both exports reached the expected state once; the retry export was
    // claimed twice (one attempt per round), never more.
    assert.equal((await exportRow(id)).status, 'Failed');
    assert.equal((await exportRow(id)).attempts, 1);
    assert.equal((await exportRow(retryId)).status, 'Pending');
    assert.equal((await exportRow(retryId)).attempts, 2);
  });

  test('dead-letter publish fails after Failed is committed: the job is requeued and its dead letter recovered on redelivery', async () => {
    const publisherFaults = { retry: 0, deadLetter: 2 };
    const worker = await startWorker({ publisherFaults });
    const { id, country } = await insertExport({ filters: '{"bogus":1}' });
    await jobPublisher.publish(id);
    const [dead] = await waitForDeadLetters(1);
    await waitForIdleQueues();
    assert.deepEqual(
      worker.deliveries.map((d) => [d.redelivered, d.settlement]),
      [
        [false, 'requeue'],
        [true, 'requeue'],
        [true, 'ack'],
      ],
    );
    assert.deepEqual(
      worker.published.map(([kind]) => kind),
      ['dead-letter-failed', 'dead-letter-failed', 'dead-letter'],
    );
    assert.equal(header(dead, 'x-export-id'), id);
    assert.equal(header(dead, 'x-recovered'), true);
    assert.equal(header(dead, 'x-failure-category'), 'permanent');
    assert.equal(header(dead, 'x-dlq-key'), `dlq:${id}:attempt-1`);
    assert.equal(header(dead, 'x-redelivered'), true);
    const row = await exportRow(id);
    assert.equal(row.status, 'Failed', 'Failed state not overwritten');
    assert.equal(row.attempts, 1, 'no attempt for the recovery');
    assert.equal(row.error_message, INVALID_FILTERS_MESSAGE);
    assert.equal(readerCalls.get(country), undefined, 'no CSV generated');
    assert.deepEqual(await drainDeadLetters(), [], 'exactly one dead letter');
  });

  test('retry publish fails: the original is requeued (not lost); attempts stay bounded', async () => {
    const publisherFaults = { retry: 1, deadLetter: 0 };
    const worker = await startWorker({ publisherFaults });
    const { id, country } = await insertExport();
    readerFaults.set(country, [systemError('EBUSY'), systemError('EBUSY')]);
    await jobPublisher.publish(id);
    const row = await waitForStatus(id, 'Completed');
    // Attempt 1 failed, its retry publish failed -> requeued -> attempt 2
    // (immediately) failed -> retry published -> attempt 3 completed.
    assert.equal(row.attempts, 3);
    assert.deepEqual(
      worker.deliveries.map((d) => [d.redelivered, d.settlement]),
      [
        [false, 'requeue'],
        [true, 'ack'],
        [false, 'ack'],
      ],
    );
    await waitForIdleQueues();
    assert.deepEqual(await drainDeadLetters(), []);
  });

  test('RabbitMQ connection lost while a job runs: the job is redelivered and skipped, not run twice', async () => {
    const existing = await waitFor(async () => {
      const names = await connectionNames();
      return names.size >= 2 ? names : null; // API + inspector
    });
    const worker = await startWorker();
    const workerConnections = await waitFor(
      async () => {
        const names = [...(await connectionNames())].filter(
          (name) => !existing.has(name),
        );
        return names.length > 0 ? names : null;
      },
      { what: "the worker's connection to be listed" },
    );
    const { id, country } = await insertExport();
    readerFaults.set(country, ['slow']);
    await jobPublisher.publish(id);
    await waitForStatus(id, 'Processing');
    // Close the worker's connection from the broker side.
    for (const name of workerConnections) {
      await management('DELETE', `/connections/${encodeURIComponent(name)}`);
    }
    // The running job cannot be acknowledged; the redelivery finds it
    // Processing (stuck until Phase 12 recovery) and skips it.
    await waitFor(() => worker.deliveries.length >= 2, {
      what: 'the redelivery',
      timeoutMs: 20_000,
    });
    assert.equal(worker.deliveries.at(-1).redelivered, true);
    assert.equal(worker.deliveries.at(-1).settlement, 'ack');
    assert.equal((await exportRow(id)).attempts, 1);
    assert.equal(readerCalls.get(country).length, 1, 'not generated twice');
    await worker.stop();
  });
});

describe('shutdown', () => {
  beforeEach(async () => {
    await stopWorkers();
    await purgeQueues();
  });

  test('an export interrupted by shutdown is retried (counts as an attempt)', async () => {
    const worker = await startWorker();
    const { id, country } = await insertExport();
    readerFaults.set(country, ['slow']);
    await jobPublisher.publish(id);
    await waitForStatus(id, 'Processing');
    await worker.stop(); // waits 1 s, aborts, records, publishes, acks
    assert.deepEqual(
      worker.published.map(([kind, info]) => [kind, info.reason, info.attempt]),
      [['retry', 'interrupted', 1]],
    );
    assert.deepEqual(
      worker.deliveries.map((d) => d.settlement),
      ['ack'],
    );
    const row = await exportRow(id);
    assert.equal(row.status, 'Pending');
    assert.equal(row.attempts, 1);
    assert.equal(row.processed_records, null);

    await startWorker();
    const done = await waitForStatus(id, 'Completed');
    assert.equal(done.attempts, 2);
    await waitForIdleQueues();
    assert.deepEqual(await drainDeadLetters(), []);
  });
});

describe('database transitions', () => {
  test('markRetryPending is fenced on status and attempts; terminal states stay terminal', async () => {
    const { id } = await insertExport();
    const claimed = await repository.claimForProcessing(id);
    assert.equal(claimed.attempt, 1);
    assert.equal(
      await repository.markRetryPending({ ...claimed, attempt: 0 }),
      false,
    );
    assert.equal(await repository.markRetryPending(claimed), true);
    let row = await exportRow(id);
    assert.equal(row.status, 'Pending');
    assert.equal(row.attempts, 1, 'attempts count claims only');
    // A second, stale call changes nothing.
    assert.equal(await repository.markRetryPending(claimed), false);
    const reclaimed = await repository.claimForProcessing(id);
    assert.equal(reclaimed.attempt, 2);
    // The stale run (attempt 1) can neither complete, fail nor reschedule.
    assert.equal(await repository.markFailed(claimed, 'x'), false);
    assert.equal(
      await repository.markCompleted(claimed, {
        fileKey: `${id}.csv`,
        totalRecords: 0,
      }),
      false,
    );
    assert.equal(await repository.markRetryPending(claimed), false);
    assert.equal(await repository.markFailed(reclaimed, 'failed'), true);
    for (const status of ['Failed']) {
      row = await exportRow(id);
      assert.equal(row.status, status);
    }
    assert.equal(await repository.markRetryPending(reclaimed), false);
    assert.equal(await repository.claimForProcessing(id), null);
    assert.equal((await exportRow(id)).attempts, 2);

    for (const status of ['Completed', 'Expired', 'Failed']) {
      const { id: finalId } = await insertExport({ status });
      const rowBefore = await exportRow(finalId);
      assert.equal(await repository.claimForProcessing(finalId), null);
      assert.equal(
        await repository.markRetryPending({
          id: finalId,
          filters: {},
          attempt: 1,
        }),
        false,
      );
      assert.deepEqual(await exportRow(finalId), rowBefore);
    }
  });

  test('a claim that fails changes nothing; a skipped job never increments attempts', async () => {
    const { id } = await insertExport({ status: 'Processing', attempts: 2 });
    assert.equal(await repository.claimForProcessing(id), null);
    assert.equal((await exportRow(id)).attempts, 2);
    const state = await repository.findJobStateById(id);
    assert.deepEqual(state, {
      status: 'Processing',
      attempts: 2,
      errorMessage: null,
    });
    assert.equal(await repository.findJobStateById(randomUUID()), null);
  });
});
