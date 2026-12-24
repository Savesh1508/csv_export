import { randomUUID } from 'node:crypto';
import {
  type FileHandle,
  lstat,
  mkdir,
  open,
  opendir,
  rename,
  rm,
  unlink,
} from 'node:fs/promises';
import { join } from 'node:path';
import { Injectable } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { ExportFilesConfig } from '../../config/configuration.js';
import type {
  ExportFileDownload,
  ExportFileUpload,
  ExportStorage,
  FileDeletion,
  StoredExportFile,
} from './export-storage.js';
import {
  checkFileKey,
  fileKeyForExport,
  LOWER_UUID,
} from './export-file-keys.js';

// Exactly the names this class creates (lower-case UUIDs): `<exportId>.csv`
// and `<exportId>.csv.<uuid>.tmp`. Nothing else in the directory is ever
// listed or deleted by the cleanup.
const STORED_FILE_PATTERN = new RegExp(
  `^(${LOWER_UUID})\\.csv(\\.${LOWER_UUID}\\.tmp)?$`,
);

function isMissing(error: unknown): boolean {
  return (error as NodeJS.ErrnoException).code === 'ENOENT';
}

/**
 * An upload to the local directory: bytes go to a temporary file
 * (`<key>.<uuid>.tmp`, created exclusively, so never shared), which
 * {@link complete} flushes to disk (fsync), closes and renames to the key
 * (atomic, replacing a file with the same key).
 */
class LocalExportFileUpload implements ExportFileUpload {
  private state: 'open' | 'completed' | 'aborted' = 'open';
  private closePromise: Promise<void> | null = null;

  constructor(
    readonly fileKey: string,
    private readonly handle: FileHandle,
    private readonly path: string,
    private readonly finalPath: string,
  ) {}

  async write(bytes: Buffer): Promise<void> {
    this.assertOpen();
    // A write may be partial; continue until every byte is written.
    let offset = 0;
    while (offset < bytes.length) {
      const { bytesWritten } = await this.handle.write(
        bytes,
        offset,
        bytes.length - offset,
      );
      offset += bytesWritten;
    }
  }

  async complete(): Promise<void> {
    this.assertOpen();
    await this.handle.sync();
    await this.close();
    await rename(this.path, this.finalPath);
    this.state = 'completed';
  }

  /**
   * Closes and deletes the temporary file; a file that is already gone is
   * not an error. The handle is closed first: Windows cannot delete open
   * files.
   */
  async abort(): Promise<void> {
    if (this.state === 'completed') {
      return;
    }
    this.state = 'aborted';
    await this.close().catch(() => undefined);
    await rm(this.path, { force: true });
  }

  /** Closes the file (once; later calls return the same promise). */
  private close(): Promise<void> {
    this.closePromise ??= this.handle.close();
    return this.closePromise;
  }

  private assertOpen(): void {
    if (this.state !== 'open') {
      throw new Error(`The upload of ${this.fileKey} is ${this.state}.`);
    }
  }
}

/**
 * ExportStorage on the local file system, in the directory EXPORT_FILES_DIR
 * (STORAGE_DRIVER=local). The worker writes files; the API streams them for
 * downloads, so both processes must use the same directory.
 *
 * `exports.file_key` is a name relative to the directory, never a
 * filesystem path. Uploads are written to a temporary file and renamed to
 * the key only once complete (see LocalExportFileUpload), so a file under its
 * final key is always complete.
 */
@Injectable()
export class LocalExportFiles implements ExportStorage {
  private readonly dir: string;

  constructor(configService: ConfigService) {
    this.dir = configService.getOrThrow<ExportFilesConfig>('exportFiles').dir;
  }

  /** Creates and opens a new temporary file for the export. */
  async beginUpload(exportId: string): Promise<ExportFileUpload> {
    const fileKey = fileKeyForExport(exportId);
    const path = join(this.dir, `${fileKey}.${randomUUID()}.tmp`);
    await mkdir(this.dir, { recursive: true });
    const handle = await open(path, 'wx');
    return new LocalExportFileUpload(
      fileKey,
      handle,
      path,
      join(this.dir, fileKey),
    );
  }

  /**
   * Opens a published file by key for streaming, or returns null if it does
   * not exist. The key must have the `<uuid>.csv` form (it comes from
   * `exports.file_key`, never from a request), so it cannot point outside
   * the directory. Opening first lets the caller answer "missing" before
   * sending any response headers. The download options are not needed:
   * the API sets the download name, and the stream is read right away.
   */
  async openDownload(fileKey: string): Promise<ExportFileDownload | null> {
    let handle: FileHandle;
    try {
      handle = await open(join(this.dir, checkFileKey(fileKey)), 'r');
    } catch (error) {
      if (isMissing(error)) {
        return null;
      }
      throw error;
    }
    try {
      const { size } = await handle.stat();
      // autoClose (default): the handle is closed when the stream ends,
      // fails or is destroyed.
      return { kind: 'stream', stream: handle.createReadStream(), size };
    } catch (error) {
      await handle.close().catch(() => undefined);
      throw error;
    }
  }

  /**
   * Deletes a published file by key (validated like {@link openDownload})
   * and tells whether it existed. Any error other than "does not exist" is
   * thrown: the file may still be there.
   *
   * A download that is streaming the file keeps its open handle and reads to
   * the end: on POSIX the name is unlinked and the data freed on close; on
   * Windows Node opens files with FILE_SHARE_DELETE, and unlinking an open
   * file works the same way (checked on Windows 11 / Node 24). A file locked
   * by another program (EBUSY / EPERM) is reported as an error.
   */
  async delete(fileKey: string): Promise<FileDeletion> {
    try {
      await unlink(join(this.dir, checkFileKey(fileKey)));
      return 'deleted';
    } catch (error) {
      if (isMissing(error)) {
        return 'missing';
      }
      throw error;
    }
  }

  /**
   * Lists the export files (published and temporary) in the directory, one
   * entry at a time (the directory is read in chunks, never as a whole).
   * Only regular files whose names match the formats this class creates are
   * returned; everything else is ignored. A missing directory lists nothing.
   */
  async *listFiles(): AsyncGenerator<StoredExportFile, void, undefined> {
    let dir;
    try {
      dir = await opendir(this.dir);
    } catch (error) {
      if (isMissing(error)) {
        return;
      }
      throw error;
    }
    // for await closes the directory when the loop ends or is abandoned.
    for await (const entry of dir) {
      if (!entry.isFile()) {
        continue;
      }
      const file = this.parseStoredName(entry.name);
      if (file !== null) {
        yield file;
      }
    }
  }

  /**
   * Deletes a file returned by {@link listFiles} unless it was modified
   * after `modifiedBefore` (still being written, or written again): returns
   * `recent` then. Errors other than "does not exist" are thrown.
   */
  async deleteIfUnmodifiedSince(
    file: StoredExportFile,
    modifiedBefore: Date,
  ): Promise<FileDeletion | 'recent'> {
    // Re-validated: only names of this storage are ever deleted.
    const parsed = this.parseStoredName(file.name);
    if (parsed === null || parsed.exportId !== file.exportId) {
      throw new Error('Invalid export file name.');
    }
    const path = join(this.dir, parsed.name);
    try {
      const stats = await lstat(path);
      if (!stats.isFile()) {
        throw new Error('Not a regular file.');
      }
      if (stats.mtime >= modifiedBefore) {
        return 'recent';
      }
      await unlink(path);
      return 'deleted';
    } catch (error) {
      if (isMissing(error)) {
        return 'missing';
      }
      throw error;
    }
  }

  private parseStoredName(name: string): StoredExportFile | null {
    const match = STORED_FILE_PATTERN.exec(name);
    if (match === null) {
      return null;
    }
    return {
      name,
      exportId: match[1],
      kind: match[2] === undefined ? 'final' : 'temporary',
    };
  }
}
