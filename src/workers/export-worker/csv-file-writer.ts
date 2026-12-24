import type { FileHandle } from 'node:fs/promises';
import { Writable } from 'node:stream';
import type { CsvChunk } from './export-csv.js';

function toError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

/**
 * The file write stream at the end of the export pipeline: writes CSV chunks
 * (object mode) to an open file and counts the customer rows written.
 *
 * - Backpressure: a chunk's callback runs only after its bytes have been
 *   written to the file (and after `onProgress`), and the buffer holds one
 *   chunk, so upstream streams wait for the disk.
 * - `recordsWritten` counts rows whose bytes the file system has accepted,
 *   never rows that were only fetched or encoded.
 * - Finishing flushes the file to disk (fsync) and closes it, so a
 *   successful pipeline means a complete, durable file. Destroying the
 *   stream (an error anywhere in the pipeline, or an abort) closes the file
 *   without flushing; the caller deletes it.
 */
export class CsvFileWriter extends Writable {
  private written = 0;
  private closePromise: Promise<void> | null = null;

  constructor(
    private readonly handle: FileHandle,
    private readonly onProgress: (recordsWritten: number) => Promise<void>,
  ) {
    super({ objectMode: true, highWaterMark: 1 });
  }

  /** Customer rows written to the file so far. */
  get recordsWritten(): number {
    return this.written;
  }

  /** Closes the file (once; later calls return the same promise). */
  close(): Promise<void> {
    this.closePromise ??= this.handle.close();
    return this.closePromise;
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

  override _final(callback: (error?: Error | null) => void): void {
    this.handle
      .sync()
      .then(() => this.close())
      .then(
        () => callback(),
        (error: unknown) => callback(toError(error)),
      );
  }

  override _destroy(
    error: Error | null,
    callback: (error?: Error | null) => void,
  ): void {
    this.close().then(
      () => callback(error),
      (closeError: unknown) => callback(error ?? toError(closeError)),
    );
  }

  private async writeChunk(chunk: CsvChunk): Promise<void> {
    const bytes = Buffer.from(chunk.text, 'utf8');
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
    if (chunk.records > 0) {
      this.written += chunk.records;
      await this.onProgress(this.written);
    }
  }
}
