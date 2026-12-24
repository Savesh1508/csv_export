import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import configuration from './config/configuration.js';
import { DatabaseModule } from './database/database.module.js';
import { ExportsModule } from './modules/exports/exports.module.js';

/**
 * Root module of the HTTP API. Customer rows are read only by the Export
 * Worker, so CustomersModule is imported there, not here.
 */
@Module({
  imports: [
    ConfigModule.forRoot({
      isGlobal: true,
      cache: true,
      load: [configuration],
    }),
    DatabaseModule,
    ExportsModule,
  ],
})
export class AppModule {}
