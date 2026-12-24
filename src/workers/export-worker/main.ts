import { Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { NestFactory } from '@nestjs/core';
import type {
  ExportFilesConfig,
  ExportRetryConfig,
  ExportWorkerConfig,
  RabbitMqConfig,
} from '../../config/configuration.js';
import { ExportWorkerModule } from './export-worker.module.js';

/**
 * Export Worker entry point: a NestJS application context without an HTTP
 * server, run independently of the API (`npm run start:worker`).
 *
 * SIGINT / SIGTERM shut it down gracefully: it stops taking new jobs, waits
 * for jobs in progress (see RABBITMQ_SHUTDOWN_TIMEOUT_MS), then closes its
 * RabbitMQ and PostgreSQL connections.
 */
async function bootstrap(): Promise<void> {
  const logger = new Logger('ExportWorker');
  const app = await NestFactory.createApplicationContext(ExportWorkerModule);
  app.enableShutdownHooks();

  const configService = app.get(ConfigService);
  const { prefetch } = configService.getOrThrow<RabbitMqConfig>('rabbitmq');
  const { batchSize } =
    configService.getOrThrow<ExportWorkerConfig>('exportWorker');
  const files = configService.getOrThrow<ExportFilesConfig>('exportFiles');
  // Where files go; never credentials.
  const storage =
    files.s3 !== null
      ? `S3 bucket ${files.s3.bucket}` +
        (files.s3.endpoint === null ? '' : ` at ${files.s3.endpoint}`)
      : `directory ${files.dir}`;
  const retry = configService.getOrThrow<ExportRetryConfig>('exportRetry');
  logger.log(
    `Export worker started: up to ${prefetch} export(s) at a time, ` +
      `${batchSize} customers per query, files in ${storage}; ` +
      `up to ${retry.maxAttempts} attempt(s) per export, retry delay ` +
      `${retry.baseDelayMs} ms doubling up to ${retry.maxDelayMs} ms.`,
  );
}

await bootstrap();
