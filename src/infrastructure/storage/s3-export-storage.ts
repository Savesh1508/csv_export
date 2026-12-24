import { once } from 'node:events';
import { PassThrough } from 'node:stream';
import {
  DeleteObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  paginateListObjectsV2,
  S3Client,
  type S3ClientConfig,
} from '@aws-sdk/client-s3';
import { Upload } from '@aws-sdk/lib-storage';
import { getSignedUrl } from '@aws-sdk/s3-request-presigner';
import type { OnApplicationShutdown } from '@nestjs/common';
import type { S3StorageConfig } from '../../config/configuration.js';
import {
  checkFileKey,
  exportIdOfFileKey,
  fileKeyForExport,
} from './export-file-keys.js';
import type {
  DownloadOptions,
  ExportFileDownload,
  ExportFileUpload,
  ExportStorage,
  FileDeletion,
  StoredExportFile,
} from './export-storage.js';

/**
 * Every object of this application lives under this prefix (the IAM policy
 * and the lifecycle rule are scoped to it): `exports/<exportId>.csv`.
 */
export const S3_KEY_PREFIX = 'exports/';

const CSV_CONTENT_TYPE = 'text/csv; charset=utf-8';

/** Time to establish a connection to S3. */
const S3_CONNECTION_TIMEOUT_MS = 5_000;
/** Time without any bytes sent or received on an open request. */
const S3_SOCKET_TIMEOUT_MS = 30_000;

/** S3 error names that mean "no such object". */
const NOT_FOUND_ERRORS = new Set(['NotFound', 'NoSuchKey']);

function isNotFound(error: unknown): boolean {
  const { name, $metadata } = error as {
    name?: unknown;
    $metadata?: { httpStatusCode?: number };
  };
  return (
    (typeof name === 'string' && NOT_FOUND_ERRORS.has(name)) ||
    $metadata?.httpStatusCode === 404
  );
}

function objectKey(fileKey: string): string {
  return S3_KEY_PREFIX + checkFileKey(fileKey);
}

/**
 * An upload to S3 through `@aws-sdk/lib-storage`: written bytes go into a
 * PassThrough that the SDK reads in parts of `uploadPartSizeBytes`, with
 * `uploadQueueSize` parts in flight (a single PutObject when the file is
 * smaller than one part). Memory stays about partSize * queueSize whatever
 * the file size.
 *
 * - {@link write} waits while the PassThrough is full, i.e. until the SDK
 *   has taken the bytes (backpressure from S3), and fails as soon as the
 *   upload has failed.
 * - {@link complete} ends the input and waits for CompleteMultipartUpload
 *   (or the PutObject): only then does the object exist, so it is never
 *   visible incomplete.
 * - {@link abort} destroys the input; the SDK then sends
 *   AbortMultipartUpload (parts are freed) and settles. abort() resolves
 *   after that, not before. (Upload.abort() would settle first and abort the
 *   multipart upload later, in the background.)
 */
class S3ExportFileUpload implements ExportFileUpload {
  private readonly input = new PassThrough();
  private readonly done: Promise<void>;
  /** Rejects when the upload fails; never resolves. */
  private readonly failed: Promise<never>;
  private state: 'open' | 'completing' | 'completed' | 'aborted' = 'open';
  private error: Error | null = null;

  constructor(
    readonly fileKey: string,
    client: S3Client,
    bucket: string,
    config: S3StorageConfig,
  ) {
    const upload = new Upload({
      client,
      params: {
        Bucket: bucket,
        Key: objectKey(fileKey),
        Body: this.input,
        ContentType: CSV_CONTENT_TYPE,
      },
      partSize: config.uploadPartSizeBytes,
      queueSize: config.uploadQueueSize,
      // Default, stated explicitly: on failure the SDK aborts the multipart
      // upload, so no parts are left behind.
      leavePartsOnError: false,
    });
    // abort() destroys the input with an error; the SDK may not be reading
    // at that moment, and an 'error' event without a listener would crash
    // the process. The SDK sees the error through its own reads.
    this.input.on('error', () => undefined);
    this.done = upload.done().then(() => undefined);
    this.failed = this.done.then(() => new Promise<never>(() => undefined));
    // Observed by write/complete/abort; never an unhandled rejection.
    this.done.catch((error: unknown) => {
      this.error = error instanceof Error ? error : new Error('Upload failed.');
    });
    this.failed.catch(() => undefined);
  }

  async write(bytes: Buffer): Promise<void> {
    this.assertState('open');
    if (this.error !== null) {
      throw this.error;
    }
    if (!this.input.write(bytes)) {
      await Promise.race([once(this.input, 'drain'), this.failed]);
    }
  }

  async complete(): Promise<void> {
    this.assertState('open');
    this.state = 'completing';
    this.input.end();
    await this.done;
    this.state = 'completed';
  }

  async abort(): Promise<void> {
    if (this.state === 'completed' || this.state === 'aborted') {
      return;
    }
    this.state = 'aborted';
    this.input.destroy(new Error('Upload aborted.'));
    // Settles once the SDK has stopped and aborted the multipart upload
    // (if it had started one). Nothing was published: the object is only
    // created by complete().
    await this.done.catch(() => undefined);
  }

  private assertState(expected: 'open'): void {
    if (this.state !== expected) {
      throw new Error(`The upload of ${this.fileKey} is ${this.state}.`);
    }
  }
}

/**
 * ExportStorage on S3 or an S3-compatible server such as MinIO
 * (STORAGE_DRIVER=s3). The API and the worker use the same bucket.
 *
 * `exports.file_key` stays `<exportId>.csv`; the object key is
 * `exports/<file_key>`. Downloads are presigned GET URLs (the API answers
 * with a redirect and never streams the file itself), valid for at most
 * S3_PRESIGNED_URL_TTL_SECONDS and never past the export's `expires_at`.
 */
export class S3ExportStorage implements ExportStorage, OnApplicationShutdown {
  private readonly client: S3Client;
  /** Signs download URLs only (no requests): may use a public endpoint. */
  private readonly presignClient: S3Client;
  private readonly bucket: string;

  constructor(private readonly config: S3StorageConfig) {
    this.bucket = config.bucket;
    const base: S3ClientConfig = {
      region: config.region,
      forcePathStyle: config.forcePathStyle,
      // The SDK has no timeouts by default: a stalled connection would hang
      // an upload, a download check or a cleanup transaction (which holds a
      // row lock) forever. A stalled request fails with TimeoutError
      // (transient); the inactivity timeout never cuts a slow but moving
      // transfer.
      requestHandler: {
        connectionTimeout: S3_CONNECTION_TIMEOUT_MS,
        socketTimeout: S3_SOCKET_TIMEOUT_MS,
      },
      ...(config.credentials === null
        ? {}
        : { credentials: config.credentials }),
    };
    this.client = new S3Client({
      ...base,
      ...(config.endpoint === null ? {} : { endpoint: config.endpoint }),
    });
    const publicEndpoint = config.publicEndpoint ?? config.endpoint;
    this.presignClient =
      publicEndpoint === config.endpoint
        ? this.client
        : new S3Client({
            ...base,
            ...(publicEndpoint === null ? {} : { endpoint: publicEndpoint }),
          });
  }

  onApplicationShutdown(): void {
    this.client.destroy();
    if (this.presignClient !== this.client) {
      this.presignClient.destroy();
    }
  }

  beginUpload(exportId: string): Promise<ExportFileUpload> {
    return Promise.resolve(
      new S3ExportFileUpload(
        fileKeyForExport(exportId),
        this.client,
        this.bucket,
        this.config,
      ),
    );
  }

  /**
   * Checks that the object exists (HeadObject, so a missing file is a 410
   * before any redirect), then signs a GET URL that makes the browser save
   * it as `filename`.
   */
  async openDownload(
    fileKey: string,
    options: DownloadOptions,
  ): Promise<ExportFileDownload | null> {
    const key = objectKey(fileKey);
    if (!(await this.exists(key))) {
      return null;
    }
    const remainingSeconds = Math.floor(
      (options.validUntil.getTime() - Date.now()) / 1000,
    );
    // The API has already checked expires_at with the database clock; a
    // URL lives at least one second.
    const expiresIn = Math.max(
      1,
      Math.min(this.config.presignedUrlTtlSeconds, remainingSeconds),
    );
    const url = await getSignedUrl(
      this.presignClient,
      new GetObjectCommand({
        Bucket: this.bucket,
        Key: key,
        ResponseContentType: CSV_CONTENT_TYPE,
        ResponseContentDisposition: `attachment; filename="${options.filename}"`,
        ResponseCacheControl: 'private, no-store',
      }),
      { expiresIn },
    );
    return { kind: 'redirect', url };
  }

  /**
   * DeleteObject succeeds whether or not the object exists, so HeadObject
   * first tells the two apart.
   */
  async delete(fileKey: string): Promise<FileDeletion> {
    const key = objectKey(fileKey);
    if (!(await this.exists(key))) {
      return 'missing';
    }
    await this.client.send(
      new DeleteObjectCommand({ Bucket: this.bucket, Key: key }),
    );
    return 'deleted';
  }

  /**
   * Lists `exports/` page by page (ListObjectsV2, 1,000 keys a page), never
   * as a whole. Only `exports/<uuid>.csv` objects are returned. There are
   * no temporary objects in S3: unfinished multipart uploads are invisible,
   * and the lifecycle rule (or MinIO itself) removes them.
   */
  async *listFiles(): AsyncGenerator<StoredExportFile, void, undefined> {
    const pages = paginateListObjectsV2(
      { client: this.client },
      { Bucket: this.bucket, Prefix: S3_KEY_PREFIX },
    );
    for await (const page of pages) {
      for (const object of page.Contents ?? []) {
        const name = object.Key?.slice(S3_KEY_PREFIX.length) ?? '';
        const exportId = exportIdOfFileKey(name);
        if (exportId !== null) {
          yield { name, exportId, kind: 'final' };
        }
      }
    }
  }

  /**
   * HeadObject, then DeleteObject if the object is older than
   * `modifiedBefore`. Not atomic, but the caller holds the export's row
   * lock, so no worker can write the object in between.
   */
  async deleteIfUnmodifiedSince(
    file: StoredExportFile,
    modifiedBefore: Date,
  ): Promise<FileDeletion | 'recent'> {
    if (
      file.kind !== 'final' ||
      exportIdOfFileKey(file.name) !== file.exportId
    ) {
      throw new Error('Invalid export file name.');
    }
    const key = objectKey(file.name);
    let lastModified: Date | undefined;
    try {
      ({ LastModified: lastModified } = await this.client.send(
        new HeadObjectCommand({ Bucket: this.bucket, Key: key }),
      ));
    } catch (error) {
      if (isNotFound(error)) {
        return 'missing';
      }
      throw error;
    }
    if (lastModified === undefined || lastModified >= modifiedBefore) {
      return 'recent';
    }
    await this.client.send(
      new DeleteObjectCommand({ Bucket: this.bucket, Key: key }),
    );
    return 'deleted';
  }

  private async exists(key: string): Promise<boolean> {
    try {
      await this.client.send(
        new HeadObjectCommand({ Bucket: this.bucket, Key: key }),
      );
      return true;
    } catch (error) {
      if (isNotFound(error)) {
        return false;
      }
      throw error;
    }
  }
}
