import { resolve } from 'node:path';

export type NodeEnv = 'development' | 'production' | 'test';

export interface AppConfig {
  nodeEnv: NodeEnv;
  port: number;
}

export interface DatabaseConfig {
  host: string;
  port: number;
  name: string;
  user: string;
  password: string;
}

export interface RabbitMqConfig {
  host: string;
  port: number;
  user: string;
  password: string;
  vhost: string;
  /** Unacknowledged messages a consumer channel may hold at once. */
  prefetch: number;
  /** How long a publish waits for the broker's confirmation. */
  publishTimeoutMs: number;
  /**
   * How long shutdown waits for messages that are being handled before it
   * asks their handlers to abort.
   */
  shutdownTimeoutMs: number;
}

export interface ExportDispatchConfig {
  /** How often undispatched Pending exports are published again. */
  retryIntervalMs: number;
}

/**
 * Local storage of generated CSV files; used by the worker (writes) and the
 * API (downloads), which must therefore use the same EXPORT_FILES_DIR.
 */
export interface ExportFilesConfig {
  /** Absolute directory where generated CSV files are stored. */
  dir: string;
}

/**
 * Expiration cleanup (Phase 09); loaded only by the worker process, which is
 * the only process that runs it.
 */
export interface ExportCleanupConfig {
  /** false: this worker process never runs the cleanup task. */
  enabled: boolean;
  /** Pause between the end of one cleanup run and the start of the next. */
  intervalMs: number;
  /** Rows (or directory entries) read per query of a cleanup run. */
  batchSize: number;
  /**
   * Leftover files (`*.tmp`, or a CSV of a Failed / Expired export) are
   * deleted only when they have not been modified for this long.
   */
  orphanFileMinAgeMs: number;
}

/** Export Worker settings; loaded only by the worker process. */
export interface ExportWorkerConfig {
  /** Customers read from PostgreSQL per keyset page (one query each). */
  batchSize: number;
}

/**
 * Retry policy of export jobs (Phase 11); loaded only by the worker process.
 * The delay before retry n (n = 1, 2, ...) is
 * `min(baseDelayMs * 2^(n - 1), maxDelayMs)`; no jitter.
 */
export interface ExportRetryConfig {
  /**
   * Processing attempts (claims) an export may use, the first one included:
   * 1 means no retry. Also the limit of claim retries (deliveries whose claim
   * failed because PostgreSQL was unavailable), which are not attempts.
   */
  maxAttempts: number;
  /** Delay before the first retry. */
  baseDelayMs: number;
  /** Upper bound of every retry delay (>= baseDelayMs). */
  maxDelayMs: number;
}

export interface Configuration {
  app: AppConfig;
  database: DatabaseConfig;
  rabbitmq: RabbitMqConfig;
  exportDispatch: ExportDispatchConfig;
  exportFiles: ExportFilesConfig;
}

const NODE_ENVS: readonly NodeEnv[] = ['development', 'production', 'test'];
const DEFAULT_PORT = 3000;
const DEFAULT_POSTGRES_HOST = '127.0.0.1';
// Matches the host port published by docker-compose.yml (see .env.example).
const DEFAULT_POSTGRES_PORT = 5433;
const DEFAULT_RABBITMQ_HOST = '127.0.0.1';
const DEFAULT_RABBITMQ_PORT = 5672;
const DEFAULT_RABBITMQ_VHOST = '/';
// Export jobs are long-running: a consumer takes one job at a time.
const DEFAULT_RABBITMQ_PREFETCH = 1;
const DEFAULT_RABBITMQ_PUBLISH_TIMEOUT_MS = 5_000;
const DEFAULT_RABBITMQ_SHUTDOWN_TIMEOUT_MS = 10_000;
const DEFAULT_EXPORT_DISPATCH_RETRY_INTERVAL_MS = 30_000;
// Relative to the working directory of the process.
const DEFAULT_EXPORT_FILES_DIR = 'storage/exports';
// Rows per keyset query: large enough to keep the number of round trips low,
// small enough that a batch (and the CSV text built from it) stays small.
const DEFAULT_EXPORT_BATCH_SIZE = 1_000;
// Same cap as CustomersService's MAX_CUSTOMERS_PER_QUERY.
const MAX_EXPORT_BATCH_SIZE = 10_000;
// Expiration needs no precision (downloads check expires_at themselves):
// one run a minute keeps the Expired status and the disk close to it.
const DEFAULT_EXPORT_CLEANUP_INTERVAL_MS = 60_000;
const DEFAULT_EXPORT_CLEANUP_BATCH_SIZE = 100;
// An active export writes its temporary file at least once per batch; an
// hour without a write means its process is gone.
const DEFAULT_EXPORT_ORPHAN_FILE_MIN_AGE_MS = 3_600_000;
// Phase 11 retry policy: 3 attempts, retries after 5 s and 10 s.
const DEFAULT_EXPORT_MAX_ATTEMPTS = 3;
// Each distinct delay is one retry queue: the cap keeps their number small.
const MAX_EXPORT_MAX_ATTEMPTS = 10;
const DEFAULT_EXPORT_RETRY_BASE_DELAY_MS = 5_000;
const DEFAULT_EXPORT_RETRY_MAX_DELAY_MS = 60_000;
const MIN_EXPORT_RETRY_DELAY_MS = 100;
const MAX_EXPORT_RETRY_DELAY_MS = 3_600_000;

function parseNodeEnv(value: string | undefined): NodeEnv {
  if (value === undefined || value === '') {
    return 'development';
  }
  if (!NODE_ENVS.includes(value as NodeEnv)) {
    throw new Error(
      `Invalid NODE_ENV "${value}". Expected one of: ${NODE_ENVS.join(', ')}.`,
    );
  }
  return value as NodeEnv;
}

function parseIntegerValue(
  name: string,
  value: string | undefined,
  defaultValue: number,
  min: number,
  max: number,
): number {
  if (value === undefined || value === '') {
    return defaultValue;
  }
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed < min || parsed > max) {
    throw new Error(
      `Invalid ${name} "${value}". Expected an integer between ${min} and ${max}.`,
    );
  }
  return parsed;
}

function parseBooleanValue(
  name: string,
  value: string | undefined,
  defaultValue: boolean,
): boolean {
  if (value === undefined || value === '') {
    return defaultValue;
  }
  if (value === 'true') {
    return true;
  }
  if (value === 'false') {
    return false;
  }
  throw new Error(`Invalid ${name} "${value}". Expected true or false.`);
}

function parsePortValue(
  name: string,
  value: string | undefined,
  defaultPort: number,
): number {
  return parseIntegerValue(name, value, defaultPort, 1, 65535);
}

function requireValue(name: string, value: string | undefined): string {
  if (value === undefined || value === '') {
    throw new Error(`Missing required environment variable ${name}.`);
  }
  return value;
}

/**
 * PostgreSQL settings only. Also used by the TypeORM CLI and scripts, which
 * must not require the settings of other services.
 */
export function loadDatabaseConfig(): DatabaseConfig {
  return {
    host: process.env.POSTGRES_HOST || DEFAULT_POSTGRES_HOST,
    port: parsePortValue(
      'POSTGRES_PORT',
      process.env.POSTGRES_PORT,
      DEFAULT_POSTGRES_PORT,
    ),
    name: requireValue('POSTGRES_DB', process.env.POSTGRES_DB),
    user: requireValue('POSTGRES_USER', process.env.POSTGRES_USER),
    password: requireValue('POSTGRES_PASSWORD', process.env.POSTGRES_PASSWORD),
  };
}

export function loadRabbitMqConfig(): RabbitMqConfig {
  return {
    host: process.env.RABBITMQ_HOST || DEFAULT_RABBITMQ_HOST,
    port: parsePortValue(
      'RABBITMQ_PORT',
      process.env.RABBITMQ_PORT,
      DEFAULT_RABBITMQ_PORT,
    ),
    user: requireValue('RABBITMQ_USER', process.env.RABBITMQ_USER),
    password: requireValue('RABBITMQ_PASSWORD', process.env.RABBITMQ_PASSWORD),
    vhost: process.env.RABBITMQ_VHOST || DEFAULT_RABBITMQ_VHOST,
    prefetch: parseIntegerValue(
      'RABBITMQ_PREFETCH',
      process.env.RABBITMQ_PREFETCH,
      DEFAULT_RABBITMQ_PREFETCH,
      1,
      1000,
    ),
    publishTimeoutMs: parseIntegerValue(
      'RABBITMQ_PUBLISH_TIMEOUT_MS',
      process.env.RABBITMQ_PUBLISH_TIMEOUT_MS,
      DEFAULT_RABBITMQ_PUBLISH_TIMEOUT_MS,
      100,
      60_000,
    ),
    shutdownTimeoutMs: parseIntegerValue(
      'RABBITMQ_SHUTDOWN_TIMEOUT_MS',
      process.env.RABBITMQ_SHUTDOWN_TIMEOUT_MS,
      DEFAULT_RABBITMQ_SHUTDOWN_TIMEOUT_MS,
      1_000,
      3_600_000,
    ),
  };
}

export function loadExportDispatchConfig(): ExportDispatchConfig {
  return {
    retryIntervalMs: parseIntegerValue(
      'EXPORT_DISPATCH_RETRY_INTERVAL_MS',
      process.env.EXPORT_DISPATCH_RETRY_INTERVAL_MS,
      DEFAULT_EXPORT_DISPATCH_RETRY_INTERVAL_MS,
      1_000,
      3_600_000,
    ),
  };
}

export function loadExportFilesConfig(): ExportFilesConfig {
  return {
    dir: resolve(process.env.EXPORT_FILES_DIR || DEFAULT_EXPORT_FILES_DIR),
  };
}

export function loadExportWorkerConfig(): ExportWorkerConfig {
  return {
    batchSize: parseIntegerValue(
      'EXPORT_BATCH_SIZE',
      process.env.EXPORT_BATCH_SIZE,
      DEFAULT_EXPORT_BATCH_SIZE,
      1,
      MAX_EXPORT_BATCH_SIZE,
    ),
  };
}

export function loadExportCleanupConfig(): ExportCleanupConfig {
  return {
    enabled: parseBooleanValue(
      'EXPORT_CLEANUP_ENABLED',
      process.env.EXPORT_CLEANUP_ENABLED,
      true,
    ),
    intervalMs: parseIntegerValue(
      'EXPORT_CLEANUP_INTERVAL_MS',
      process.env.EXPORT_CLEANUP_INTERVAL_MS,
      DEFAULT_EXPORT_CLEANUP_INTERVAL_MS,
      1_000,
      86_400_000,
    ),
    batchSize: parseIntegerValue(
      'EXPORT_CLEANUP_BATCH_SIZE',
      process.env.EXPORT_CLEANUP_BATCH_SIZE,
      DEFAULT_EXPORT_CLEANUP_BATCH_SIZE,
      1,
      10_000,
    ),
    orphanFileMinAgeMs: parseIntegerValue(
      'EXPORT_ORPHAN_FILE_MIN_AGE_MS',
      process.env.EXPORT_ORPHAN_FILE_MIN_AGE_MS,
      DEFAULT_EXPORT_ORPHAN_FILE_MIN_AGE_MS,
      60_000,
      604_800_000,
    ),
  };
}

export function loadExportRetryConfig(): ExportRetryConfig {
  const maxAttempts = parseIntegerValue(
    'EXPORT_MAX_ATTEMPTS',
    process.env.EXPORT_MAX_ATTEMPTS,
    DEFAULT_EXPORT_MAX_ATTEMPTS,
    1,
    MAX_EXPORT_MAX_ATTEMPTS,
  );
  const baseDelayMs = parseIntegerValue(
    'EXPORT_RETRY_BASE_DELAY_MS',
    process.env.EXPORT_RETRY_BASE_DELAY_MS,
    DEFAULT_EXPORT_RETRY_BASE_DELAY_MS,
    MIN_EXPORT_RETRY_DELAY_MS,
    MAX_EXPORT_RETRY_DELAY_MS,
  );
  const maxDelayMs = parseIntegerValue(
    'EXPORT_RETRY_MAX_DELAY_MS',
    process.env.EXPORT_RETRY_MAX_DELAY_MS,
    DEFAULT_EXPORT_RETRY_MAX_DELAY_MS,
    MIN_EXPORT_RETRY_DELAY_MS,
    MAX_EXPORT_RETRY_DELAY_MS,
  );
  if (maxDelayMs < baseDelayMs) {
    throw new Error(
      `Invalid EXPORT_RETRY_MAX_DELAY_MS "${maxDelayMs}". Expected a value ` +
        `not smaller than EXPORT_RETRY_BASE_DELAY_MS (${baseDelayMs}).`,
    );
  }
  return { maxAttempts, baseDelayMs, maxDelayMs };
}

/**
 * Additional configuration of the worker process (`exportWorker`,
 * `exportCleanup`, `exportRetry`).
 */
export const exportWorkerConfiguration = (): {
  exportWorker: ExportWorkerConfig;
  exportCleanup: ExportCleanupConfig;
  exportRetry: ExportRetryConfig;
} => ({
  exportWorker: loadExportWorkerConfig(),
  exportCleanup: loadExportCleanupConfig(),
  exportRetry: loadExportRetryConfig(),
});

export default (): Configuration => ({
  app: {
    nodeEnv: parseNodeEnv(process.env.NODE_ENV),
    port: parsePortValue('PORT', process.env.PORT, DEFAULT_PORT),
  },
  database: loadDatabaseConfig(),
  rabbitmq: loadRabbitMqConfig(),
  exportDispatch: loadExportDispatchConfig(),
  exportFiles: loadExportFilesConfig(),
});
