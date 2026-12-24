import { join } from 'node:path';
import type { PostgresDataSourceOptions } from 'typeorm/driver/postgres/PostgresDataSourceOptions.js';
import type { DatabaseConfig } from '../config/configuration.js';

// Glob patterns need forward slashes, also on Windows. The patterns match the
// compiled `.js` files in `dist/`: the application and the TypeORM CLI both
// run from the build output.
const SRC_ROOT = join(import.meta.dirname, '..').replaceAll('\\', '/');

export const ENTITIES_GLOB = `${SRC_ROOT}/**/*.entity.js`;
export const MIGRATIONS_GLOB = `${SRC_ROOT}/database/migrations/*.js`;

/**
 * The single source of TypeORM connection options, shared by the NestJS
 * application (DatabaseModule) and the TypeORM CLI (data-source.ts).
 *
 * The schema is managed only by migrations, which are run explicitly with the
 * `migration:*` npm scripts. Connecting never changes the schema.
 */
export function buildTypeOrmOptions(
  database: DatabaseConfig,
): PostgresDataSourceOptions {
  return {
    type: 'postgres',
    host: database.host,
    port: database.port,
    database: database.name,
    username: database.user,
    password: database.password,
    entities: [ENTITIES_GLOB],
    migrations: [MIGRATIONS_GLOB],
    migrationsTableName: 'migrations',
    // Never let TypeORM change the schema on its own.
    synchronize: false,
    migrationsRun: false,
    dropSchema: false,
    // Do not run `CREATE EXTENSION` on connect. UUID defaults use
    // gen_random_uuid(), which is built into PostgreSQL 13+ (no extension).
    installExtensions: false,
    uuidExtension: 'pgcrypto',
    logging: ['error', 'warn'],
  };
}
