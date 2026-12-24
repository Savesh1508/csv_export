import { createHash } from 'node:crypto';
import { Injectable, type OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { ConsumeMessage, MessageProperties, Options } from 'amqplib';
import type { ExportRetryConfig } from '../../config/configuration.js';
import { RabbitMqConnection } from '../../infrastructure/rabbitmq/rabbitmq.connection.js';
import {
  assertRetryTopology,
  EXPORT_DEAD_ROUTING_KEY,
  EXPORTS_DEAD_LETTER_EXCHANGE,
  EXPORTS_RETRY_EXCHANGE,
  retryRoutingKey,
} from '../../infrastructure/rabbitmq/rabbitmq.topology.js';
import { retryDelaysMs } from './export-retry.policy.js';

/**
 * Headers this application sets on retry and dead-letter messages. All values
 * are ids, counts, fixed codes or timestamps: never customer data, CSV
 * content, error texts, paths or stack traces.
 */
export const RETRY_HEADERS = {
  exportId: 'x-export-id',
  /** `exports.attempts` of the attempt that failed (post-claim retries). */
  attempt: 'x-export-attempt',
  /** Claim retries so far (deliveries whose claim failed); not attempts. */
  claimRetries: 'x-claim-retries',
  retryReason: 'x-retry-reason',
  retryDelayMs: 'x-retry-delay-ms',
  /** messageId of the first message of this job (the API's publish). */
  originalMessageId: 'x-original-message-id',
} as const;

export const DEAD_LETTER_HEADERS = {
  exportId: 'x-export-id',
  category: 'x-failure-category',
  reason: 'x-failure-reason',
  attempts: 'x-attempts',
  claimRetries: 'x-claim-retries',
  failedAt: 'x-failed-at',
  /** Deterministic key, also the messageId: duplicates have the same key. */
  key: 'x-dlq-key',
  /** true when published again for an export already Failed. */
  recovered: 'x-recovered',
  originalExchange: 'x-original-exchange',
  originalRoutingKey: 'x-original-routing-key',
  originalMessageId: 'x-original-message-id',
  redelivered: 'x-redelivered',
} as const;

/** Why a job ended up in the dead-letter queue. */
export type DeadLetterCategory =
  /** Known not to succeed on retry (e.g. invalid stored filters). */
  | 'permanent'
  /** The last allowed attempt failed transiently. */
  | 'attempts-exhausted'
  /** An error that is not on the transient list (never retried). */
  | 'unclassified'
  /** The body is not a valid export job message. */
  | 'malformed'
  /** The export does not exist. */
  | 'missing'
  /** The claim kept failing (PostgreSQL unavailable); export left Pending. */
  | 'claim-unavailable'
  /** Neither the outcome nor a retry could be recorded, and no retry left. */
  | 'outcome-unrecorded';

export interface DeadLetter {
  category: DeadLetterCategory;
  /** Safe reason code (see FailureClassification.reason). */
  reason: string;
  /** null when the body could not be parsed. */
  exportId: string | null;
  /** `exports.attempts`, when known. */
  attempts: number | null;
  recovered?: boolean;
}

export interface RetryMessage {
  exportId: string;
  delayMs: number;
  reason: string;
  /** `exports.attempts` of the failed attempt; null for claim retries. */
  attempt: number | null;
  /** Claim retries including this one (0 for post-claim retries). */
  claimRetries: number;
}

/** Reads an integer header (AMQP tables may carry numbers or strings). */
export function integerHeader(
  message: ConsumeMessage,
  name: string,
): number | null {
  const value: unknown = message.properties.headers?.[name];
  const parsed = typeof value === 'string' ? Number(value) : value;
  return typeof parsed === 'number' && Number.isInteger(parsed) && parsed >= 0
    ? parsed
    : null;
}

function stringHeader(message: ConsumeMessage, name: string): string | null {
  const value: unknown = message.properties.headers?.[name];
  return typeof value === 'string' && value !== '' ? value : null;
}

/** messageId of the job's first message, carried along by retries. */
export function originalMessageId(message: ConsumeMessage): string | null {
  const carried = stringHeader(message, RETRY_HEADERS.originalMessageId);
  if (carried !== null) {
    return carried;
  }
  const id: unknown = message.properties.messageId;
  return typeof id === 'string' && id !== '' ? id : null;
}

/**
 * Deterministic dead-letter key: the same failure always gets the same key,
 * so a dead letter published twice (redelivery, crash before the ack) can be
 * recognized as a duplicate.
 */
export function deadLetterKey(
  message: ConsumeMessage,
  deadLetter: DeadLetter,
): string {
  const { exportId, attempts, category } = deadLetter;
  if (exportId === null) {
    const digest = createHash('sha256')
      .update(message.content)
      .digest('hex')
      .slice(0, 32);
    return `dlq:malformed:${originalMessageId(message) ?? digest}`;
  }
  switch (category) {
    case 'permanent':
    case 'attempts-exhausted':
    case 'unclassified':
      if (attempts !== null && attempts > 0) {
        // One terminal failure per export: the Failed attempt.
        return `dlq:${exportId}:attempt-${attempts}`;
      }
      return `dlq:${exportId}:${category}:${originalMessageId(message) ?? 'unknown'}`;
    case 'missing':
      return `dlq:${exportId}:missing`;
    default:
      return `dlq:${exportId}:${category}:${originalMessageId(message) ?? 'unknown'}`;
  }
}

/** The original message's properties worth keeping on a republished copy. */
function carriedProperties(properties: MessageProperties): Options.Publish {
  const carried: Options.Publish = {};
  if (typeof properties.contentType === 'string') {
    carried.contentType = properties.contentType;
  }
  if (typeof properties.contentEncoding === 'string') {
    carried.contentEncoding = properties.contentEncoding;
  }
  if (typeof properties.type === 'string') {
    carried.type = properties.type;
  }
  if (typeof properties.appId === 'string') {
    carried.appId = properties.appId;
  }
  if (typeof properties.timestamp === 'number') {
    carried.timestamp = properties.timestamp;
  }
  return carried;
}

/**
 * Publishes delayed retries and dead letters of export jobs (Phase 11),
 * persistent and mandatory, and waits for the publisher confirm: a resolved
 * call means the broker has stored the message. Throws RabbitMqPublishError
 * otherwise (the caller must then not acknowledge the original delivery).
 *
 * The body is always the original message's bytes (never parsed and
 * re-encoded, so even a malformed body is kept exactly). Metadata goes into
 * headers; RabbitMQ's own x-death headers are not copied (each retry queue
 * adds its own on expiry).
 *
 * Declares the retry queues of the configured policy on every (re)connect.
 */
@Injectable()
export class ExportJobRetryPublisher implements OnModuleInit {
  private readonly retryConfig: ExportRetryConfig;

  constructor(
    private readonly rabbitMq: RabbitMqConnection,
    configService: ConfigService,
  ) {
    this.retryConfig =
      configService.getOrThrow<ExportRetryConfig>('exportRetry');
  }

  onModuleInit(): void {
    const delays = retryDelaysMs(this.retryConfig);
    this.rabbitMq.addTopology((channel) =>
      assertRetryTopology(channel, delays),
    );
  }

  /** Publishes a copy of `message` to the retry queue of `delayMs`. */
  publishRetry(message: ConsumeMessage, retry: RetryMessage): Promise<void> {
    const headers: Record<string, unknown> = {
      [RETRY_HEADERS.exportId]: retry.exportId,
      [RETRY_HEADERS.claimRetries]: retry.claimRetries,
      [RETRY_HEADERS.retryReason]: retry.reason,
      [RETRY_HEADERS.retryDelayMs]: retry.delayMs,
    };
    if (retry.attempt !== null) {
      headers[RETRY_HEADERS.attempt] = retry.attempt;
    }
    const original = originalMessageId(message);
    if (original !== null) {
      headers[RETRY_HEADERS.originalMessageId] = original;
    }
    return this.rabbitMq.publish(
      EXPORTS_RETRY_EXCHANGE,
      retryRoutingKey(retry.delayMs),
      message.content,
      {
        ...carriedProperties(message.properties),
        headers,
      },
    );
  }

  /** Publishes `message` (original bytes) to the dead-letter queue. */
  publishDeadLetter(
    message: ConsumeMessage,
    deadLetter: DeadLetter,
  ): Promise<void> {
    const key = deadLetterKey(message, deadLetter);
    const headers: Record<string, unknown> = {
      [DEAD_LETTER_HEADERS.category]: deadLetter.category,
      [DEAD_LETTER_HEADERS.reason]: deadLetter.reason,
      [DEAD_LETTER_HEADERS.failedAt]: new Date().toISOString(),
      [DEAD_LETTER_HEADERS.key]: key,
      [DEAD_LETTER_HEADERS.recovered]: deadLetter.recovered === true,
      [DEAD_LETTER_HEADERS.originalExchange]: message.fields.exchange,
      [DEAD_LETTER_HEADERS.originalRoutingKey]: message.fields.routingKey,
      [DEAD_LETTER_HEADERS.redelivered]: message.fields.redelivered,
    };
    if (deadLetter.exportId !== null) {
      headers[DEAD_LETTER_HEADERS.exportId] = deadLetter.exportId;
    }
    if (deadLetter.attempts !== null) {
      headers[DEAD_LETTER_HEADERS.attempts] = deadLetter.attempts;
    }
    const claimRetries = integerHeader(message, RETRY_HEADERS.claimRetries);
    if (claimRetries !== null) {
      headers[DEAD_LETTER_HEADERS.claimRetries] = claimRetries;
    }
    const original = originalMessageId(message);
    if (original !== null) {
      headers[DEAD_LETTER_HEADERS.originalMessageId] = original;
    }
    return this.rabbitMq.publish(
      EXPORTS_DEAD_LETTER_EXCHANGE,
      EXPORT_DEAD_ROUTING_KEY,
      message.content,
      {
        ...carriedProperties(message.properties),
        messageId: key,
        headers,
      },
    );
  }
}
