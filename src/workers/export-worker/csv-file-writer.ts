import { Writable } from 'node:stream';
import type { ExportFileUpload } from '../../infrastructure/storage/export-storage.js';
import type { CsvChunk } from './export-csv.js';

function toError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

/**
 * The write stream at the end of the export pipeline: writes CSV chunks
 * (object mode) to a storage upload and counts the customer rows written.
 *
 * - Backpressure: a chunk's callback runs only after the storage has
 *   accepted its bytes (and after `onProgress`), and the buffer holds one
 *   chunk, so upstream streams wait for the storage.
 * - `recordsWritten` counts rows whose bytes the storage has accepted,
 *   never rows that were only fetched or encoded.
 * - The upload is neither completed nor aborted here: the caller completes
 *   it after a successful pipeline (once the row counts are checked) and
 *   aborts it after a failed one.
 */
export class CsvFileWriter extends Writable {
  private written = 0;

  constructor(
    private readonly upload: ExportFileUpload,
    private readonly onProgress: (recordsWritten: number) => Promise<void>,
  ) {
    super({ objectMode: true, highWaterMark: 1 });
  }

  /** Customer rows written to the upload so far. */
  get recordsWritten(): number {
    return this.written;
  }

  override _write(
    chunk: CsvChunk,
    _encoding: BufferEncoding,
    callback: (error?: Error | null) => void,
  ): void {
    this.writeChunk(chunk).then(
      () => callback(),
      (error: unknown) => callback(toError(error)),
    );
  }

  private async writeChunk(chunk: CsvChunk): Promise<void> {
    await this.upload.write(Buffer.from(chunk.text, 'utf8'));
    if (chunk.records > 0) {
      this.written += chunk.records;
      await this.onProgress(this.written);
    }
  }
}
