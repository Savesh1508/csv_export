import { Module } from '@nestjs/common';
import { RabbitMqConnection } from './rabbitmq.connection.js';

/** The application's RabbitMQ connection, publisher and consumers. */
@Module({
  providers: [RabbitMqConnection],
  exports: [RabbitMqConnection],
})
export class RabbitMqModule {}
