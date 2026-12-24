import { Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module.js';
import type { AppConfig } from './config/configuration.js';

const GLOBAL_PREFIX = 'api';

async function bootstrap(): Promise<void> {
  const logger = new Logger('Bootstrap');
  const app = await NestFactory.create(AppModule);

  app.setGlobalPrefix(GLOBAL_PREFIX);
  app.enableShutdownHooks();

  const configService = app.get(ConfigService);
  const { port, nodeEnv } = configService.getOrThrow<AppConfig>('app');

  await app.listen(port);

  logger.log(
    `Application is running on http://localhost:${port}/${GLOBAL_PREFIX} (${nodeEnv})`,
  );
}

await bootstrap();
