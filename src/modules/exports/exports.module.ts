import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { RabbitMqModule } from '../../infrastructure/rabbitmq/rabbitmq.module.js';
import { LocalExportFiles } from '../../infrastructure/storage/local-export-files.js';
import { Export } from './entities/export.entity.js';
import { ExportsController } from './exports.controller.js';
import { ExportsRepository } from './exports.repository.js';
import { ExportsService } from './exports.service.js';
import { ExportDispatchRetryTask } from './messaging/export-dispatch-retry.task.js';
import { ExportDispatchService } from './messaging/export-dispatch.service.js';
import { ExportJobPublisher } from './messaging/export-job.publisher.js';

/**
 * Export requests: creation with idempotency (POST /exports), publishing of
 * export jobs to RabbitMQ with retry of failed dispatches, status
 * (GET /exports/:id) and download of completed files
 * (GET /exports/:id/download, read from EXPORT_FILES_DIR).
 *
 * The API does not consume export jobs: the Export Worker
 * (src/workers/export-worker) is the only consumer.
 */
@Module({
  imports: [TypeOrmModule.forFeature([Export]), RabbitMqModule],
  controllers: [ExportsController],
  providers: [
    ExportsRepository,
    ExportsService,
    LocalExportFiles,
    ExportJobPublisher,
    ExportDispatchService,
    ExportDispatchRetryTask,
  ],
})
export class ExportsModule {}
