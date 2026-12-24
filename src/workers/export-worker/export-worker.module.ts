import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { TypeOrmModule } from '@nestjs/typeorm';
import configuration, {
  exportWorkerConfiguration,
} from '../../config/configuration.js';
import { DatabaseModule } from '../../database/database.module.js';
import { RabbitMqModule } from '../../infrastructure/rabbitmq/rabbitmq.module.js';
import { CustomersModule } from '../../modules/customers/customers.module.js';
import { Export } from '../../modules/exports/entities/export.entity.js';
import { ExportsRepository } from '../../modules/exports/exports.repository.js';
import { ExportCleanupTask } from './export-cleanup.task.js';
import { ExportJobConsumer } from './export-job.consumer.js';
import { ExportJobRetryPublisher } from './export-job-retry.publisher.js';
import { ExportProcessor } from './export-processor.service.js';
import { LocalExportFiles } from '../../infrastructure/storage/local-export-files.js';

/**
 * Root module of the Export Worker process (src/workers/export-worker/main.ts).
 * It has no HTTP server and does not import ExportsModule, so the API's
 * controllers and dispatch retry task never run in the worker.
 *
 * The worker also runs the expiration cleanup (ExportCleanupTask): it is the
 * only process that deletes export files.
 *
 * Retries and dead letters (Phase 11): ExportJobRetryPublisher declares the
 * retry queues of EXPORT_MAX_ATTEMPTS / EXPORT_RETRY_*_DELAY_MS and
 * publishes retries and dead letters for ExportJobConsumer.
 */
@Module({
  imports: [
    ConfigModule.forRoot({
      isGlobal: true,
      cache: true,
      load: [configuration, exportWorkerConfiguration],
    }),
    DatabaseModule,
    RabbitMqModule,
    CustomersModule,
    TypeOrmModule.forFeature([Export]),
  ],
  providers: [
    ExportsRepository,
    LocalExportFiles,
    ExportProcessor,
    ExportJobRetryPublisher,
    ExportJobConsumer,
    ExportCleanupTask,
  ],
})
export class ExportWorkerModule {}
