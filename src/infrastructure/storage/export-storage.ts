import type { Readable } from 'node:stream';

/**
 * Storage of generated CSV files. The worker and the API depend
 * only on this interface, injected with the {@link EXPORT_STORAGE} token;
 * StorageModule binds it to the implementation selected by STORAGE_DRIVER.
 *
 * A file is identified by its key, `<exportId>.csv`, which is what
 * `exports.file_key` stores. A key is never a path or a URL, and is always
 * validated by the implementation before use.
 */
export interface ExportStorage {
  /**
   * Starts writing the file of an export. Nothing is visible under the key
   * until {@link ExportFileUpload.complete} succeeds.
   */
  beginUpload(exportId: string): Promise<ExportFileUpload>;

  /**
   * Prepares a published file for download, or returns null if it does not
   * exist.
   */
  openDownload(
    fileKey: string,
    options: DownloadOptions,
  ): Promise<ExportFileDownload | null>;

  /**
   * Deletes a published file and tells whether it existed. An error means
   * the file may still be there.
   */
  delete(fileKey: string): Promise<FileDeletion>;

  /**
   * Lists the export files (published and unpublished) one at a time, never
   * as a whole listing. Only files this storage created are returned.
   */
  listFiles(): AsyncIterable<StoredExportFile>;

  /**
   * Deletes a file returned by {@link listFiles} unless it was modified at
   * or after `modifiedBefore` (returns `recent` then).
   */
  deleteIfUnmodifiedSince(
    file: StoredExportFile,
    modifiedBefore: Date,
  ): Promise<FileDeletion | 'recent'>;
}

/** Injection token of {@link ExportStorage}. */
export const EXPORT_STORAGE = Symbol('EXPORT_STORAGE');

/**
 * A file being written. Bytes are appended with {@link write}; the file
 * becomes visible under {@link fileKey} only when {@link complete} succeeds,
 * so a published file is always complete. On any failure the caller calls
 * {@link abort}.
 */
export interface ExportFileUpload {
  /** The key the file gets when it is completed. */
  readonly fileKey: string;

  /**
   * Appends bytes. Resolves once the storage has accepted them, so a
   * caller that waits for each write follows the storage's pace
   * (backpressure).
   */
  write(bytes: Buffer): Promise<void>;

  /** Makes the written content durable and publishes it under the key. */
  complete(): Promise<void>;

  /**
   * Discards everything written. Safe to call more than once, and after a
   * failed write or complete. Never publishes anything.
   */
  abort(): Promise<void>;
}

export interface DownloadOptions {
  /** The name the client should save the file under. */
  readonly filename: string;
  /**
   * When the file stops being downloadable (the export's `expires_at`): a
   * download URL never outlives it.
   */
  readonly validUntil: Date;
}

/** How a published file is delivered to the client. */
export type ExportFileDownload =
  /** The API sends the content itself. */
  | {
      readonly kind: 'stream';
      /** Reads the whole file; releases it when it ends or is destroyed. */
      readonly stream: Readable;
      /** Size in bytes. */
      readonly size: number;
    }
  /** The client is redirected to a short-lived URL of the storage. */
  | { readonly kind: 'redirect'; readonly url: string };

/** Result of deleting a file: `missing` means it did not exist. */
export type FileDeletion = 'deleted' | 'missing';

/** A file of the storage found by {@link ExportStorage.listFiles}. */
export interface StoredExportFile {
  /** Name within the storage, as created by it (never a path). */
  readonly name: string;
  /** The export the file was written for. */
  readonly exportId: string;
  /** `final`: the published `<exportId>.csv`; `temporary`: unpublished. */
  readonly kind: 'final' | 'temporary';
}
