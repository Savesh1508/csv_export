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

/** Implementations of ExportStorage that STORAGE_DRIVER can select. */
export type StorageDriver = 'local' | 's3';

/** `s3` driver: bucket, connection and upload settings. */
export interface S3StorageConfig {
  bucket: string;
  region: string;
  /** Custom endpoint (MinIO); null: AWS S3. */
  endpoint: string | null;
  /**
   * Endpoint written into presigned download URLs, for clients that reach
   * the storage under another address; null: the same as `endpoint`.
   */
  publicEndpoint: string | null;
  /** true: bucket in the path (MinIO); false: virtual-hosted (AWS). */
  forcePathStyle: boolean;
  /** Static credentials; null: the default AWS credential chain. */
  credentials: { accessKeyId: string; secretAccessKey: string } | null;
  /** Upper bound of a presigned download URL's lifetime. */
  presignedUrlTtlSeconds: number;
  /** Multipart upload part size (S3 minimum: 5 MiB). */
  uploadPartSizeBytes: number;
  /** Parts uploaded at once; memory per upload is about partSize * this. */
  uploadQueueSize: number;
}

/**
 * Storage of generated CSV files; used by the worker (writes, cleanup) and
 * the API (downloads), which must therefore use the same settings.
 */
export interface ExportFilesConfig {
  /** Implementation of ExportStorage (STORAGE_DRIVER). */
  driver: StorageDriver;
  /** `local` driver: absolute directory where the CSV files are stored. */
  dir: string;
  /** `s3` driver settings; null for other drivers (not loaded). */
  s3: S3StorageConfig | null;
}

/**
 * Expiration cleanup; loaded only by the worker process, which is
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
 * Retry policy of export jobs; loaded only by the worker process.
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
const STORAGE_DRIVERS: readonly StorageDriver[] = ['local', 's3'];
const DEFAULT_S3_REGION = 'us-east-1';
// Short-lived: a download URL is used right away by the client.
const DEFAULT_S3_PRESIGNED_URL_TTL_SECONDS = 300;
// 16 MiB parts x 10,000 parts (the S3 limit) = objects up to ~160 GiB.
const DEFAULT_S3_UPLOAD_PART_SIZE_MB = 16;
const DEFAULT_S3_UPLOAD_QUEUE_SIZE = 4;
const DEFAULT_STORAGE_DRIVER: StorageDriver = 'local';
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
// Default retry policy: 6 attempts (5 retries), retries after 5, 10, 20, 40
// and 80 s.
const DEFAULT_EXPORT_MAX_ATTEMPTS = 6;
// Each distinct delay is one retry queue: the cap keeps their number small.
const MAX_EXPORT_MAX_ATTEMPTS = 10;
const DEFAULT_EXPORT_RETRY_BASE_DELAY_MS = 5_000;
const DEFAULT_EXPORT_RETRY_MAX_DELAY_MS = 80_000;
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

function parseStorageDriver(value: string | undefined): StorageDriver {
  if (value === undefined || value === '') {
    return DEFAULT_STORAGE_DRIVER;
  }
  if (!STORAGE_DRIVERS.includes(value as StorageDriver)) {
    throw new Error(
      `Invalid STORAGE_DRIVER "${value}". Expected one of: ${STORAGE_DRIVERS.join(', ')}.`,
    );
  }
  return value as StorageDriver;
}

function parseUrlValue(name: string, value: string | undefined): string | null {
  if (value === undefined || value === '') {
    return null;
  }
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new Error(`Invalid ${name} "${value}". Expected an http(s) URL.`);
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    throw new Error(`Invalid ${name} "${value}". Expected an http(s) URL.`);
  }
  return value;
}

export function loadS3StorageConfig(): S3StorageConfig {
  const accessKeyId = process.env.S3_ACCESS_KEY_ID || null;
  const secretAccessKey = process.env.S3_SECRET_ACCESS_KEY || null;
  if ((accessKeyId === null) !== (secretAccessKey === null)) {
    throw new Error(
      'Set both S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY, or neither ' +
        '(the default AWS credential chain is used then).',
    );
  }
  const endpoint = parseUrlValue('S3_ENDPOINT', process.env.S3_ENDPOINT);
  return {
    bucket: requireValue('S3_BUCKET', process.env.S3_BUCKET),
    region: process.env.S3_REGION || DEFAULT_S3_REGION,
    endpoint,
    publicEndpoint: parseUrlValue(
      'S3_PUBLIC_ENDPOINT',
      process.env.S3_PUBLIC_ENDPOINT,
    ),
    forcePathStyle: parseBooleanValue(
      'S3_FORCE_PATH_STYLE',
      process.env.S3_FORCE_PATH_STYLE,
      // A custom endpoint is usually MinIO-like (bucket in the path).
      endpoint !== null,
    ),
    credentials:
      accessKeyId !== null && secretAccessKey !== null
        ? { accessKeyId, secretAccessKey }
        : null,
    presignedUrlTtlSeconds: parseIntegerValue(
      'S3_PRESIGNED_URL_TTL_SECONDS',
      process.env.S3_PRESIGNED_URL_TTL_SECONDS,
      DEFAULT_S3_PRESIGNED_URL_TTL_SECONDS,
      1,
      3_600,
    ),
    uploadPartSizeBytes:
      parseIntegerValue(
        'S3_UPLOAD_PART_SIZE_MB',
        process.env.S3_UPLOAD_PART_SIZE_MB,
        DEFAULT_S3_UPLOAD_PART_SIZE_MB,
        5,
        512,
      ) *
      1024 *
      1024,
    uploadQueueSize: parseIntegerValue(
      'S3_UPLOAD_QUEUE_SIZE',
      process.env.S3_UPLOAD_QUEUE_SIZE,
      DEFAULT_S3_UPLOAD_QUEUE_SIZE,
      1,
      16,
    ),
  };
}

export function loadExportFilesConfig(): ExportFilesConfig {
  const driver = parseStorageDriver(process.env.STORAGE_DRIVER);
  return {
    driver,
    dir: resolve(process.env.EXPORT_FILES_DIR || DEFAULT_EXPORT_FILES_DIR),
    // Only the selected driver's settings are required.
    s3: driver === 's3' ? loadS3StorageConfig() : null,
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
