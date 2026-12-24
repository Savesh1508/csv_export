import 'reflect-metadata';
import { existsSync } from 'node:fs';
import { DataSource } from 'typeorm';
import { loadDatabaseConfig } from '../config/configuration.js';
import { buildTypeOrmOptions } from './typeorm.config.js';

/**
 * DataSource used only by the TypeORM CLI (see the `migration:*` npm scripts).
 * The CLI runs outside NestJS, so `.env` is loaded here. Variables already set
 * in the shell take precedence over `.env`, as in the application.
 */
if (existsSync('.env')) {
  process.loadEnvFile('.env');
}

export default new DataSource(buildTypeOrmOptions(loadDatabaseConfig()));
