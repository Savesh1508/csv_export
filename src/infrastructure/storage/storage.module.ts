import { Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { ExportFilesConfig } from '../../config/configuration.js';
import { EXPORT_STORAGE, type ExportStorage } from './export-storage.js';
import { LocalExportFiles } from './local-export-files.js';
import { S3ExportStorage } from './s3-export-storage.js';

/**
 * Provides {@link EXPORT_STORAGE}: the ExportStorage implementation selected
 * by STORAGE_DRIVER (`local`: LocalExportFiles, `s3`: S3ExportStorage).
 * Imported by the API (downloads) and the Export Worker (writes, cleanup);
 * nothing else names an implementation.
 */
@Module({
  providers: [
    {
      provide: EXPORT_STORAGE,
      inject: [ConfigService],
      useFactory: (configService: ConfigService): ExportStorage => {
        const config =
          configService.getOrThrow<ExportFilesConfig>('exportFiles');
        switch (config.driver) {
          case 'local':
            return new LocalExportFiles(configService);
          case 's3':
            if (config.s3 === null) {
              throw new Error('S3 storage settings are not loaded.');
            }
            return new S3ExportStorage(config.s3);
        }
      },
    },
  ],
  exports: [EXPORT_STORAGE],
})
export class StorageModule {}
