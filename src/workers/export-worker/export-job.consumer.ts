import { Injectable, Logger, type OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { ConsumeMessage } from 'amqplib';
import { errorMessage } from '../../common/error-message.js';
import type { ExportRetryConfig } from '../../config/configuration.js';
import {
  RabbitMqConnection,
  type RabbitMqConsumer,
  type RabbitMqSettlement,
} from '../../infrastructure/rabbitmq/rabbitmq.connection.js';
import { EXPORT_JOBS_QUEUE } from '../../infrastructure/rabbitmq/rabbitmq.topology.js';
import {
  InvalidExportJobMessageError,
  parseExportJobMessage,
} from '../../modules/exports/messaging/export-job.message.js';
import {
  type DeadLetter,
  ExportJobRetryPublisher,
  integerHeader,
  RETRY_HEADERS,
} from './export-job-retry.publisher.js';
import {
  ExportProcessor,
  type ExportJobResult,
  failedExportCategory,
} from './export-processor.service.js';
import { canRetryClaim, retryDelayMs } from './export-retry.policy.js';

/**
 * The Export Worker's consumer of `exports.jobs` (manual acknowledgements,
 * at most RABBITMQ_PREFETCH jobs in progress per worker process).
 *
 * Every delivery ends with exactly one settlement, and a message is
 * acknowledged only once its outcome is durable: committed in PostgreSQL
 * and, where the outcome needs a message, that message confirmed by the
 * broker:
 *
 * | Result of ExportProcessor.run             | Message published first          |
 * |-------------------------------------------|----------------------------------|
 * | completed, superseded, skipped            | none                             |
 * | retry (export Pending again)              | retry, delay of attempt n        |
 * | failed (permanent / exhausted / unknown)  | dead letter                      |
 * | already-failed (redelivery, duplicate)    | dead letter again (same key)     |
 * | missing export                            | dead letter                      |
 * | invalid message                           | dead letter (original bytes)     |
 * | claim-failed, transient, retries left     | retry, x-claim-retries + 1       |
 * | claim-failed, otherwise                   | dead letter (export left Pending)|
 * | unrecorded (export stays Processing)      | retry copy, else dead letter     |
 *
 * If that publish is not confirmed, the message is NOT acknowledged: it is
 * requeued (nack with requeue) and handled again. PostgreSQL state decides
 * what happens on every delivery, so a requeued or duplicate message is
 * harmless: a Pending export is claimed once (claims are serialized and
 * fenced on `attempts`), Completed / Expired / Processing are skipped, and a
 * Failed export only gets its dead letter published again (no state change,
 * no CSV, no attempt), which is how a dead letter whose publish failed after
 * Failed was committed is recovered.
 */
@Injectable()
export class ExportJobConsumer implements OnModuleInit, RabbitMqConsumer {
  readonly name = 'export-worker';
  readonly queue = EXPORT_JOBS_QUEUE;

  private readonly logger = new Logger(ExportJobConsumer.name);
  private readonly retryConfig: ExportRetryConfig;

  constructor(
    private readonly rabbitMq: RabbitMqConnection,
    private readonly processor: ExportProcessor,
    private readonly retryPublisher: ExportJobRetryPublisher,
    configService: ConfigService,
  ) {
    this.retryConfig =
      configService.getOrThrow<ExportRetryConfig>('exportRetry');
  }

  onModuleInit(): void {
    this.rabbitMq.addConsumer(this);
  }

  async handle(
    message: ConsumeMessage,
    signal: AbortSignal,
  ): Promise<RabbitMqSettlement> {
    let exportId: string;
    try {
      exportId = parseExportJobMessage(message.content).exportId;
    } catch (error) {
      if (!(error instanceof InvalidExportJobMessageError)) {
        throw error;
      }
      this.logger.warn(
        `Invalid export job message ${String(message.properties.messageId)}: ` +
          `${error.message}.`,
      );
      return this.deadLetter(message, {
        category: 'malformed',
        reason: 'invalid-message',
        exportId: null,
        attempts: null,
      });
    }

    const claimRetries =
      integerHeader(message, RETRY_HEADERS.claimRetries) ?? 0;
    this.logger.log(
      `Received job for export ${exportId} ` +
        `(message ${String(message.properties.messageId)}, ` +
        `redelivered: ${message.fields.redelivered}` +
        (claimRetries > 0 ? `, claim retries: ${claimRetries}` : '') +
        ').',
    );

    const result = await this.processor.run(exportId, signal);
    const settlement = await this.settle(
      message,
      exportId,
      claimRetries,
      result,
    );
    this.logger.log(
      `Job for export ${exportId} done: ${result.outcome} (${settlement}).`,
    );
    return settlement;
  }

  private async settle(
    message: ConsumeMessage,
    exportId: string,
    claimRetries: number,
    result: ExportJobResult,
  ): Promise<RabbitMqSettlement> {
    switch (result.outcome) {
      case 'completed':
      case 'superseded':
      case 'skipped':
        return 'ack';

      case 'retry':
        return this.retry(message, {
          exportId,
          delayMs: retryDelayMs(result.attempt, this.retryConfig),
          reason: result.reason,
          attempt: result.attempt,
          claimRetries: 0,
        });

      case 'failed':
        return this.deadLetter(message, {
          category: result.category,
          reason: result.reason,
          exportId,
          attempts: result.attempt,
        });

      case 'already-failed':
        return this.deadLetter(message, {
          category: failedExportCategory(result.errorMessage),
          reason: 'recovered',
          exportId,
          attempts: result.attempts,
          recovered: true,
        });

      case 'missing':
        return this.deadLetter(message, {
          category: 'missing',
          reason: 'export-not-found',
          exportId,
          attempts: null,
        });

      case 'claim-failed':
        if (result.transient && canRetryClaim(claimRetries, this.retryConfig)) {
          return this.retry(message, {
            exportId,
            delayMs: retryDelayMs(claimRetries + 1, this.retryConfig),
            reason: result.reason,
            attempt: null,
            claimRetries: claimRetries + 1,
          });
        }
        return this.deadLetter(message, {
          category: result.transient ? 'claim-unavailable' : 'unclassified',
          reason: result.reason,
          exportId,
          attempts: null,
        });

      case 'unrecorded': {
        // The export stays Processing: a delayed copy checks its state again
        // later (Pending -> claimed; Failed -> dead letter; still Processing
        // -> skipped; nothing recovers stuck exports yet). With no retry queue at all
        // (EXPORT_MAX_ATTEMPTS=1), the job goes to the dead-letter queue.
        if (this.retryConfig.maxAttempts > 1) {
          const retry = Math.min(
            result.attempt,
            this.retryConfig.maxAttempts - 1,
          );
          return this.retry(message, {
            exportId,
            delayMs: retryDelayMs(retry, this.retryConfig),
            reason: result.reason,
            attempt: result.attempt,
            claimRetries: 0,
          });
        }
        return this.deadLetter(message, {
          category: 'outcome-unrecorded',
          reason: result.reason,
          exportId,
          attempts: result.attempt,
        });
      }
    }
  }

  /** Publishes the retry, then acks; requeues if it is not confirmed. */
  private async retry(
    message: ConsumeMessage,
    retry: Parameters<ExportJobRetryPublisher['publishRetry']>[1],
  ): Promise<RabbitMqSettlement> {
    try {
      await this.retryPublisher.publishRetry(message, retry);
    } catch (error) {
      this.logger.error(
        `Export ${retry.exportId}: retry message could not be published ` +
          `(${errorMessage(error)}); the job is requeued, not acknowledged.`,
      );
      return 'requeue';
    }
    this.logger.log(
      `Export ${retry.exportId}: retry scheduled in ${retry.delayMs} ms ` +
        (retry.attempt !== null
          ? `(after attempt ${retry.attempt} of ${this.retryConfig.maxAttempts}).`
          : `(claim retry ${retry.claimRetries}).`),
    );
    return 'ack';
  }

  /** Publishes the dead letter, then acks; requeues if not confirmed. */
  private async deadLetter(
    message: ConsumeMessage,
    deadLetter: DeadLetter,
  ): Promise<RabbitMqSettlement> {
    const subject =
      deadLetter.exportId === null
        ? `message ${String(message.properties.messageId)}`
        : `export ${deadLetter.exportId}`;
    try {
      await this.retryPublisher.publishDeadLetter(message, deadLetter);
    } catch (error) {
      this.logger.error(
        `Dead letter of ${subject} (${deadLetter.category}) could not be ` +
          `published (${errorMessage(error)}); the job is requeued, not acknowledged.`,
      );
      return 'requeue';
    }
    this.logger.warn(
      `Dead letter of ${subject} published (${deadLetter.category}: ` +
        `${deadLetter.reason}).`,
    );
    return 'ack';
  }
}
