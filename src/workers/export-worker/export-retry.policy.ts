import type { ExportRetryConfig } from '../../config/configuration.js';

/**
 * Delay before retry `retry` (1 = the first retry, after attempt 1):
 * `min(baseDelayMs * 2^(retry - 1), maxDelayMs)`. No jitter.
 */
export function retryDelayMs(retry: number, config: ExportRetryConfig): number {
  if (!Number.isInteger(retry) || retry < 1) {
    throw new RangeError(`Invalid retry number ${retry}.`);
  }
  // 2^(retry - 1) grows past maxDelayMs long before it loses precision.
  const delay = config.baseDelayMs * 2 ** (retry - 1);
  return Math.min(delay, config.maxDelayMs);
}

/**
 * The distinct retry delays a configuration can use (retries 1 ..
 * maxAttempts - 1), ascending: one retry queue each. Empty when maxAttempts
 * is 1 (no retries).
 */
export function retryDelaysMs(config: ExportRetryConfig): number[] {
  const delays = new Set<number>();
  for (let retry = 1; retry < config.maxAttempts; retry++) {
    delays.add(retryDelayMs(retry, config));
  }
  return [...delays].sort((a, b) => a - b);
}

/**
 * True if a processing attempt that failed transiently may be retried:
 * attempts are counted by PostgreSQL (`exports.attempts`, incremented only by
 * a successful claim), and at most maxAttempts are made.
 */
export function canRetryAttempt(
  attempt: number,
  config: ExportRetryConfig,
): boolean {
  return attempt < config.maxAttempts;
}

/**
 * True if a delivery whose claim failed transiently (PostgreSQL unavailable)
 * may be retried, given the claim retries it already had (`x-claim-retries`).
 * Claim retries are not processing attempts; they use the same limit and
 * backoff.
 */
export function canRetryClaim(
  claimRetries: number,
  config: ExportRetryConfig,
): boolean {
  return claimRetries + 1 < config.maxAttempts;
}
