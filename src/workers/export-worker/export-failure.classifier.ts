import { InvalidCustomerFiltersError } from '../../modules/customers/customer-filters.js';

/**
 * Category of a processing failure:
 * - `transient`: on an explicit list of temporary infrastructure errors
 *   (PostgreSQL connectivity / resource / concurrency errors, network
 *   errors, temporary file-system errors) or a shutdown interruption. May be
 *   retried.
 * - `permanent`: known not to succeed on retry (invalid stored filters or
 *   other known processing errors).
 * - `unclassified`: anything else. Treated like `permanent` (never retried),
 *   so an unknown error can never cause a retry loop; reported separately so
 *   that operators can tell it apart.
 */
export type FailureCategory = 'transient' | 'permanent' | 'unclassified';

export interface FailureClassification {
  category: FailureCategory;
  /**
   * Short, safe code for logs and dead-letter metadata (no message text,
   * data or paths), e.g. `pg-08006`, `fs-EBUSY`, `interrupted`.
   */
  reason: string;
}

/**
 * Raised by the export worker for a failure whose message is safe to store
 * in `exports.error_message` and show to users (see ExportProcessor).
 */
export class ExportProcessingError extends Error {
  /** Safe reason code reported when this error is permanent. */
  readonly reason: string;

  constructor(
    publicMessage: string,
    options?: { cause?: unknown; reason?: string },
  ) {
    super(publicMessage, options);
    this.name = 'ExportProcessingError';
    this.reason = options?.reason ?? 'processing-error';
  }
}

/** The run was aborted because the worker is shutting down. Transient. */
export class ExportInterruptedError extends ExportProcessingError {
  constructor(publicMessage: string, options?: { cause?: unknown }) {
    super(publicMessage, options);
    this.name = 'ExportInterruptedError';
  }
}

/**
 * PostgreSQL SQLSTATEs that describe a temporary condition. Class 08
 * (connection exception) is matched by prefix.
 */
const TRANSIENT_SQLSTATES = new Set([
  '40001', // serialization_failure
  '40P01', // deadlock_detected
  '53000', // insufficient_resources
  '53100', // disk_full
  '53200', // out_of_memory
  '53300', // too_many_connections
  '55P03', // lock_not_available
  '57014', // query_canceled (statement timeout)
  '57P01', // admin_shutdown
  '57P02', // crash_shutdown
  '57P03', // cannot_connect_now
  '58000', // system_error
  '58030', // io_error
]);

/** Node.js system error codes of temporary network conditions. */
const TRANSIENT_NETWORK_CODES = new Set([
  'ECONNREFUSED',
  'ECONNRESET',
  'ECONNABORTED',
  'ETIMEDOUT',
  'EPIPE',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ENETDOWN',
  'EAI_AGAIN',
]);

/**
 * Node.js system error codes of temporary file-system conditions. EPERM is
 * included because on Windows it is what a rename or delete gets while
 * another program (antivirus, indexer) holds the file. EACCES, ENOENT,
 * ENOTDIR, EISDIR, EEXIST, EROFS are not: retrying does not fix them.
 */
const TRANSIENT_FILE_SYSTEM_CODES = new Set([
  'EBUSY',
  'EAGAIN',
  'EMFILE',
  'ENFILE',
  'ENOSPC',
  'EIO',
  'EPERM',
]);

/**
 * Errors of the pg driver / pool that have no code, matched by message.
 * Only these fixed driver texts are matched, never user data.
 */
const TRANSIENT_PG_MESSAGES = [
  /^Connection terminated/,
  /^timeout exceeded when trying to connect/,
  /^Client has encountered a connection error and is not queryable/,
  /^Cannot use a pool after calling end on the pool/,
];

const MAX_DEPTH = 8;

/** The error and everything it wraps (cause, driverError, AggregateError). */
function errorChain(error: unknown): unknown[] {
  const seen = new Set<unknown>();
  const chain: unknown[] = [];
  const visit = (value: unknown, depth: number): void => {
    if (value === null || value === undefined || seen.has(value)) {
      return;
    }
    if (depth > MAX_DEPTH) {
      return;
    }
    seen.add(value);
    chain.push(value);
    if (typeof value !== 'object') {
      return;
    }
    const record = value as Record<string, unknown>;
    // TypeORM QueryFailedError keeps the pg error in driverError.
    visit(record.driverError, depth + 1);
    visit(record.cause, depth + 1);
    if (value instanceof AggregateError) {
      for (const inner of value.errors) {
        visit(inner, depth + 1);
      }
    }
  };
  visit(error, 0);
  return chain;
}

function codeOf(value: unknown): string | null {
  if (typeof value !== 'object' || value === null) {
    return null;
  }
  const code = (value as { code?: unknown }).code;
  return typeof code === 'string' ? code : null;
}

function transientReason(value: unknown): string | null {
  const code = codeOf(value);
  if (code !== null) {
    // Node.js codes first: some (EBUSY, EPIPE) also look like a SQLSTATE.
    if (TRANSIENT_NETWORK_CODES.has(code)) {
      return `net-${code}`;
    }
    if (TRANSIENT_FILE_SYSTEM_CODES.has(code)) {
      return `fs-${code}`;
    }
    if (
      /^[0-9A-Z]{5}$/.test(code) &&
      (code.startsWith('08') || TRANSIENT_SQLSTATES.has(code))
    ) {
      return `pg-${code}`;
    }
  }
  if (
    value instanceof Error &&
    TRANSIENT_PG_MESSAGES.some((pattern) => pattern.test(value.message))
  ) {
    return 'pg-connection';
  }
  return null;
}

/**
 * Classifies a processing failure. Conservative: only the listed errors are
 * transient; anything not recognized is `unclassified` and never retried.
 *
 * Precedence: a shutdown interruption is transient; then a known permanent
 * error anywhere in the chain wins (e.g. invalid filters wrapping a pg
 * error); then a transient code anywhere in the chain.
 */
export function classifyExportFailure(error: unknown): FailureClassification {
  if (error instanceof ExportInterruptedError) {
    return { category: 'transient', reason: 'interrupted' };
  }
  const chain = errorChain(error);
  for (const value of chain) {
    if (value instanceof InvalidCustomerFiltersError) {
      return { category: 'permanent', reason: 'invalid-filters' };
    }
  }
  for (const value of chain) {
    if (
      value instanceof ExportProcessingError &&
      !(value instanceof ExportInterruptedError)
    ) {
      return { category: 'permanent', reason: value.reason };
    }
  }
  for (const value of chain) {
    const reason = transientReason(value);
    if (reason !== null) {
      return { category: 'transient', reason };
    }
  }
  return { category: 'unclassified', reason: 'unclassified-error' };
}
