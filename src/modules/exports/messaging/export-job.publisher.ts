import { Injectable } from '@nestjs/common';
import { RabbitMqConnection } from '../../../infrastructure/rabbitmq/rabbitmq.connection.js';
import {
  EXPORT_REQUESTED_ROUTING_KEY,
  EXPORTS_EXCHANGE,
} from '../../../infrastructure/rabbitmq/rabbitmq.topology.js';
import {
  EXPORT_JOB_MESSAGE_TYPE,
  serializeExportJobMessage,
} from './export-job.message.js';

const APP_ID = 'async-csv-export';

/** Publishes export jobs to the `exports` exchange. */
@Injectable()
export class ExportJobPublisher {
  constructor(private readonly rabbitMq: RabbitMqConnection) {}

  /** True when a job can be published right now. */
  isReady(): boolean {
    return this.rabbitMq.isConnected();
  }

  /**
   * Publishes a persistent export job and waits for the broker's confirm.
   * Throws RabbitMqPublishError when it is not confirmed.
   */
  publish(exportId: string): Promise<void> {
    return this.rabbitMq.publish(
      EXPORTS_EXCHANGE,
      EXPORT_REQUESTED_ROUTING_KEY,
      serializeExportJobMessage(exportId),
      {
        contentType: 'application/json',
        contentEncoding: 'utf-8',
        type: EXPORT_JOB_MESSAGE_TYPE,
        appId: APP_ID,
        timestamp: Math.floor(Date.now() / 1000),
      },
    );
  }
}
