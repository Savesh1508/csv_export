# Async CSV Export

A NestJS service for exporting filtered customer records to CSV files in the background.

> **Overview.** `POST /api/exports` validates the filters, stores the export request (idempotent per user with `Idempotency-Key`) and publishes a job to RabbitMQ. A separate **Export Worker** process consumes the job, streams the matching customers from PostgreSQL with keyset pagination into S3 (MinIO locally) with a multipart upload, in bounded memory, and marks the export `Completed` or `Failed`. `GET /api/exports/:id` returns the status, and `GET /api/exports/:id/download` redirects the owner to a short-lived presigned URL (or streams the file with local storage). Completed exports can be downloaded for 24 hours; the worker then deletes the file and marks the export `Expired`. Transient failures are retried with exponential backoff through RabbitMQ retry queues; jobs that cannot succeed go to a dead-letter queue. Not implemented: rate limiting and recovery of exports stuck in `Processing` after a worker crash.

## Technology stack

Currently used:

| Component     | Technology                                                            |
| ------------- | --------------------------------------------------------------------- |
| Runtime       | Node.js 24+ (ES modules)                                              |
| Language      | TypeScript (strict mode)                                              |
| Framework     | NestJS 12 (Express platform)                                          |
| Configuration | `@nestjs/config`                                                      |
| Database      | PostgreSQL via TypeORM 1.x (`@nestjs/typeorm`, `pg`), migrations only |
| Messaging     | RabbitMQ via `amqplib` 2.x (publisher confirms, connection recovery)  |
| Validation    | `class-validator` + `class-transformer` (NestJS `ValidationPipe`)     |
| Linting       | ESLint 10 + `typescript-eslint`                                       |
| Formatting    | Prettier                                                              |
| Local infra   | Docker Compose: PostgreSQL 18, RabbitMQ 4 (management), MinIO (S3)    |

CSV files are generated with `csv-stringify`. S3 is reached with the AWS SDK v3 (`@aws-sdk/client-s3`, `@aws-sdk/lib-storage` for multipart uploads, `@aws-sdk/s3-request-presigner` for download URLs). See [S3 bucket](#s3-bucket) and [S3 storage](#s3-storage).

## Prerequisites

- Node.js **24** or newer
- npm **11** or newer
- Docker with Docker Compose v2 (`docker compose`)

## Installation

```bash
npm install
```

## Environment setup

Copy the example file and adjust values if needed:

```bash
cp .env.example .env
```

| Variable   | Default       | Description                                         |
| ---------- | ------------- | --------------------------------------------------- |
| `NODE_ENV` | `development` | One of `development`, `production`, `test`.         |
| `PORT`     | `3000`        | HTTP port the API listens on (integer `1`–`65535`). |

Both variables are optional. The app falls back to the defaults above, and it refuses to start if a value is invalid.

The application and the TypeORM CLI connect to PostgreSQL using the same `POSTGRES_*` variables as Docker Compose, plus `POSTGRES_HOST`:

| Variable            | Default     | Description                                                  |
| ------------------- | ----------- | ------------------------------------------------------------ |
| `POSTGRES_HOST`     | `127.0.0.1` | PostgreSQL host (application only; Compose does not use it). |
| `POSTGRES_PORT`     | `5433`      | PostgreSQL port (the host port published by Compose).        |
| `POSTGRES_DB`       | (required)  | Database name.                                               |
| `POSTGRES_USER`     | (required)  | Database user.                                               |
| `POSTGRES_PASSWORD` | (required)  | Database password.                                           |

The app refuses to start if `POSTGRES_DB`, `POSTGRES_USER` or `POSTGRES_PASSWORD` is missing. These must match the credentials the PostgreSQL volume was **first initialised** with (see the note below). Variables set in the shell take precedence over `.env`. `.env` is git-ignored and must never be committed.

The application connects to RabbitMQ using the same `RABBITMQ_*` variables as Docker Compose, plus the application-only settings below:

| Variable                            | Default     | Description                                                                           |
| ----------------------------------- | ----------- | ------------------------------------------------------------------------------------- |
| `RABBITMQ_HOST`                     | `127.0.0.1` | RabbitMQ host (application only).                                                     |
| `RABBITMQ_PORT`                     | `5672`      | AMQP port (the host port published by Compose).                                       |
| `RABBITMQ_USER`                     | (required)  | RabbitMQ user.                                                                        |
| `RABBITMQ_PASSWORD`                 | (required)  | RabbitMQ password.                                                                    |
| `RABBITMQ_VHOST`                    | `/`         | Virtual host.                                                                         |
| `RABBITMQ_PREFETCH`                 | `1`         | Unacknowledged messages per consumer (`1`–`1000`).                                    |
| `RABBITMQ_PUBLISH_TIMEOUT_MS`       | `5000`      | How long a publish waits for the broker's confirm (`100`–`60000`).                    |
| `RABBITMQ_SHUTDOWN_TIMEOUT_MS`      | `10000`     | How long shutdown waits for jobs in progress before aborting them (`1000`–`3600000`). |
| `EXPORT_DISPATCH_RETRY_INTERVAL_MS` | `30000`     | How often undispatched exports are published again (`1000`–`3600000`).                |

The app refuses to start if `RABBITMQ_USER` or `RABBITMQ_PASSWORD` is missing or any value above is invalid. The TypeORM CLI needs only the `POSTGRES_*` variables.

The Export Worker uses the same `POSTGRES_*` and `RABBITMQ_*` variables, plus the variables below. `STORAGE_DRIVER`, `EXPORT_FILES_DIR` and the `S3_*` variables are also read by the API, which serves downloads from the storage, so the API and the worker must use the same storage settings.

| Variable            | Default           | Description                                                                          |
| ------------------- | ----------------- | ------------------------------------------------------------------------------------ |
| `STORAGE_DRIVER`    | `local`           | `s3` (S3 bucket, see below; `.env.example` sets it) or `local` (`EXPORT_FILES_DIR`). |
| `EXPORT_FILES_DIR`  | `storage/exports` | `local` driver: directory for generated CSV files (relative: from the working dir).  |
| `EXPORT_BATCH_SIZE` | `1000`            | Customers read per keyset-pagination query while streaming an export (`1`–`10000`).  |

Expiration cleanup (worker only, see [Expiration and cleanup](#expiration-and-cleanup)):

| Variable                        | Default   | Description                                                                                                                        |
| ------------------------------- | --------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `EXPORT_CLEANUP_ENABLED`        | `true`    | `false` turns the cleanup task off in this worker process.                                                                         |
| `EXPORT_CLEANUP_INTERVAL_MS`    | `60000`   | Pause between two cleanup runs (`1000`–`86400000`).                                                                                |
| `EXPORT_CLEANUP_BATCH_SIZE`     | `100`     | Expired exports (or directory entries) handled per query (`1`–`10000`).                                                            |
| `EXPORT_ORPHAN_FILE_MIN_AGE_MS` | `3600000` | Leftover files (`*.tmp`, CSVs of `Failed`/`Expired` exports) are deleted only once unmodified for this long (`60000`–`604800000`). |

Retries and dead letters (worker only, see [Retries and dead-letter queue](#retries-and-dead-letter-queue)):

| Variable                     | Default | Description                                                                                                    |
| ---------------------------- | ------- | -------------------------------------------------------------------------------------------------------------- |
| `EXPORT_MAX_ATTEMPTS`        | `6`     | Processing attempts per export, the first one included (`1`–`10`; `1` = no retry). Also the claim-retry limit. |
| `EXPORT_RETRY_BASE_DELAY_MS` | `5000`  | Delay before the first retry (`100`–`3600000`); doubles with every further retry.                              |
| `EXPORT_RETRY_MAX_DELAY_MS`  | `80000` | Upper bound of every retry delay (`100`–`3600000`); must not be smaller than `EXPORT_RETRY_BASE_DELAY_MS`.     |

The worker refuses to start if a value is invalid.

In the worker, `RABBITMQ_PREFETCH` is the number of exports one worker process handles at the same time (the limit on concurrent exports per process).

`EXPORT_JOB_CONSUMER_ENABLED` has been removed and is ignored if it is set. The API never consumes export jobs. Jobs are consumed only by a running worker process (`npm run start:worker*`), so starting the worker is the explicit way to turn processing on.

Docker Compose reads the following variables from `.env`. The credentials are required (Compose refuses to start without them), and the host ports fall back to the defaults shown. Replace the `change_me_*` passwords with your own local values.

| Variable                   | Example                | Description                                               |
| -------------------------- | ---------------------- | --------------------------------------------------------- |
| `POSTGRES_PORT`            | `5433`                 | Host port mapped to PostgreSQL (`5432` in the container). |
| `POSTGRES_DB`              | `csv_export`           | Database created on first start.                          |
| `POSTGRES_USER`            | `csv_export`           | Database superuser created on first start.                |
| `POSTGRES_PASSWORD`        | `change_me_postgres`   | Password for `POSTGRES_USER`.                             |
| `RABBITMQ_PORT`            | `5672`                 | Host port for AMQP.                                       |
| `RABBITMQ_MANAGEMENT_PORT` | `15672`                | Host port for the management UI/HTTP API.                 |
| `RABBITMQ_USER`            | `csv_export`           | RabbitMQ user created on first start.                     |
| `RABBITMQ_PASSWORD`        | `change_me_rabbitmq`   | Password for `RABBITMQ_USER`.                             |
| `MINIO_ROOT_USER`          | `csv_export_admin`     | MinIO administrator (used only by `minio-init`).          |
| `MINIO_ROOT_PASSWORD`      | `change_me_minio_root` | Password for `MINIO_ROOT_USER` (at least 8 characters).   |
| `MINIO_PORT`               | `9000`                 | Host port for the S3 API.                                 |
| `MINIO_CONSOLE_PORT`       | `9001`                 | Host port for the MinIO web console.                      |
| `MINIO_KMS_SECRET_KEY`     | `minio-kms:<base64>`   | Built-in KMS key for SSE-S3 (32 random bytes, base64).    |
| `S3_BUCKET`                | `csv-exports`          | Bucket created and configured by `minio-init`.            |
| `S3_ACCESS_KEY_ID`         | `csv-export-app`       | Application user created by `minio-init`.                 |
| `S3_SECRET_ACCESS_KEY`     | `change_me_s3_app`     | Its secret key (at least 8 characters).                   |

With `STORAGE_DRIVER=s3` the API and the worker also read (both refuse to start on an invalid value):

| Variable                                    | Default                 | Description                                                                    |
| ------------------------------------------- | ----------------------- | ------------------------------------------------------------------------------ |
| `S3_BUCKET`                                 | (required)              | Bucket of the export files (objects `exports/<exportId>.csv`).                 |
| `S3_REGION`                                 | `us-east-1`             | Region of the bucket.                                                          |
| `S3_ENDPOINT`                               | (empty: AWS S3)         | Custom endpoint, e.g. MinIO `http://127.0.0.1:9000`.                           |
| `S3_FORCE_PATH_STYLE`                       | `true` with an endpoint | Bucket in the URL path (MinIO); `false` for AWS.                               |
| `S3_ACCESS_KEY_ID` / `S3_SECRET_ACCESS_KEY` | (empty)                 | Both or neither. Empty: the default AWS credential chain (role, profile, SSO). |
| `S3_PUBLIC_ENDPOINT`                        | (empty: `S3_ENDPOINT`)  | Endpoint written into download URLs, when clients reach the storage elsewhere. |
| `S3_PRESIGNED_URL_TTL_SECONDS`              | `300`                   | Lifetime of a download URL (`1`–`3600`); never past the export's `expires_at`. |
| `S3_UPLOAD_PART_SIZE_MB`                    | `16`                    | Multipart part size (`5`–`512`); 10,000 parts make objects up to ~160 GiB.     |
| `S3_UPLOAD_QUEUE_SIZE`                      | `4`                     | Parts uploaded at once (`1`–`16`); memory per export ≈ part size × this.       |

The default PostgreSQL host port is `5433`, so it doesn't clash with a locally installed PostgreSQL on `5432`.

> Users and passwords are applied **only when a volume is first initialised**. After changing them, reset the volumes (see below) or change them inside the running service.

## Local infrastructure (Docker Compose)

`docker-compose.yml` runs only the backing services (PostgreSQL, RabbitMQ, MinIO). The API (and the worker, later) run on the host and connect through `127.0.0.1`. Every port is bound to `127.0.0.1` only.

| Service    | Image                                      | Host port(s)                                | Volume          | Healthcheck                                                                       |
| ---------- | ------------------------------------------ | ------------------------------------------- | --------------- | --------------------------------------------------------------------------------- |
| PostgreSQL | `postgres:18-alpine`                       | `POSTGRES_PORT`                             | `postgres-data` | `pg_isready`                                                                      |
| RabbitMQ   | `rabbitmq:4-management-alpine`             | `RABBITMQ_PORT`, `RABBITMQ_MANAGEMENT_PORT` | `rabbitmq-data` | `rabbitmq-diagnostics check_port_connectivity`                                    |
| MinIO      | `pgsty/minio:RELEASE.2026-04-17T00-00-00Z` | `MINIO_PORT`, `MINIO_CONSOLE_PORT`          | `minio-data`    | `curl /minio/health/live`                                                         |
| minio-init | (same image)                               | —                                           | —               | healthy once the bucket is configured (then idles; a failed setup exits non-zero) |

```bash
docker compose up -d --wait        # start everything and wait until all services are healthy
docker compose ps                  # status and health
docker compose logs -f [service]   # follow logs (postgres | rabbitmq | minio | minio-init)
docker compose stop                # stop containers, keep containers and volumes
docker compose down                # remove containers and network, keep volumes (data survives)
docker compose down -v             # ALSO delete volumes: wipes all local data
```

RabbitMQ management UI: <http://localhost:15672> (log in with `RABBITMQ_USER` / `RABBITMQ_PASSWORD`).

MinIO console: <http://localhost:9001> (log in with `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`).

### S3 bucket

Exports are stored in a private S3 bucket (`STORAGE_DRIVER=s3`). Locally the bucket lives in **MinIO**, an S3-compatible server, so the project runs without an AWS account. The application talks to it with the AWS SDK, exactly as to AWS S3; only the endpoint and credentials differ. MinIO's upstream project no longer publishes Docker images, so Compose uses a community build pinned to a release.

`minio-init` runs [`infra/minio/init.sh`](./infra/minio/init.sh) on every `docker compose up`, then stays up, idle, and reports healthy, so `docker compose up --wait` returns only once the bucket is ready. (`--wait` treats any stopped container as a failure, even a one-shot that succeeded.) Each step converges to the same state, so running it again changes nothing:

| Setting            | Local (MinIO)                                                                | AWS S3                                                                |
| ------------------ | ---------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| Bucket             | `S3_BUCKET`, un-versioned                                                    | same; names are global, so pick a unique one                          |
| Public access      | anonymous access `private`                                                   | Block Public Access (all four), ACLs disabled (`BucketOwnerEnforced`) |
| Encryption         | default SSE-S3 (`MINIO_KMS_SECRET_KEY`)                                      | default SSE-S3 (`AES256`)                                             |
| TLS only           | — (local HTTP)                                                               | bucket policy denying `aws:SecureTransport = false`                   |
| Lifecycle          | `exports/` objects expire after 2 days                                       | same, plus abort incomplete multipart uploads after 1 day             |
| Unfinished uploads | removed by MinIO after 24 h (`stale_uploads_expiry`)                         | lifecycle rule above                                                  |
| Application access | user `S3_ACCESS_KEY_ID` with [`app-policy.json`](./infra/s3/app-policy.json) | same policy, attached to the role the API and worker run as           |

- **Keys.** Every object lives under `exports/`, as `exports/<exportId>.csv`.
- **Lifecycle is a backstop.** The 24-hour limit is enforced by the application: downloads check `expires_at`, and the cleanup task deletes files and marks exports `Expired`. S3 lifecycle works in whole days (rounded up to midnight UTC) and runs asynchronously. A 2-day rule removes anything the cleanup missed, and never deletes a file that can still be downloaded.
- **Least privilege.** The application policy allows only `PutObject`, `GetObject`, `DeleteObject`, `AbortMultipartUpload` and `ListMultipartUploadParts` on `exports/*`, plus `ListBucket` on the bucket (for the orphan sweep; also needed on AWS so that a missing object is a `404`, not a `403`: S3 hides missing keys from callers without `ListBucket`, and a prefix condition does not apply to `HeadObject`). The bucket holds only export files. It cannot change bucket settings, policies or lifecycle, cannot write outside `exports/`, and cannot create buckets. The root credentials are used only by `minio-init`.

**Real AWS.** The same files configure an AWS bucket with the AWS CLI. These commands have not been run against AWS in this project (MinIO only):

```bash
BUCKET=csv-exports-<unique-suffix>
REGION=us-east-1   # other regions: add --create-bucket-configuration LocationConstraint=$REGION

aws s3api create-bucket --bucket "$BUCKET" --region "$REGION"
aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-ownership-controls --bucket "$BUCKET" \
  --ownership-controls 'Rules=[{ObjectOwnership=BucketOwnerEnforced}]'
aws s3api put-bucket-encryption --bucket "$BUCKET" --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
aws s3api put-bucket-lifecycle-configuration --bucket "$BUCKET" \
  --lifecycle-configuration file://infra/s3/lifecycle.json
sed "s/BUCKET_NAME/$BUCKET/g" infra/s3/bucket-policy.json > bucket-policy.json
aws s3api put-bucket-policy --bucket "$BUCKET" --policy file://bucket-policy.json
sed "s/BUCKET_NAME/$BUCKET/g" infra/s3/app-policy.json > app-policy.json
aws iam create-policy --policy-name csv-export-app --policy-document file://app-policy.json
# Attach it to the IAM role (or user) the API and the worker run as:
aws iam attach-role-policy --role-name <app-role> \
  --policy-arn arn:aws:iam::<account-id>:policy/csv-export-app
```

On AWS, leave `S3_ENDPOINT`, `S3_ACCESS_KEY_ID` and `S3_SECRET_ACCESS_KEY` empty and set `S3_FORCE_PATH_STYLE=false`: the SDK then uses the default AWS credential chain (IAM role, profile or SSO), so no long-lived keys are stored.

### S3 storage

With `STORAGE_DRIVER=s3` (the setting in `.env.example`), `S3ExportStorage` ([`src/infrastructure/storage/s3-export-storage.ts`](./src/infrastructure/storage/s3-export-storage.ts)) implements the storage abstraction. Nothing else in the application knows which storage is used.

- **Streaming multipart upload.** The worker's CSV stream is written into `Upload` from `@aws-sdk/lib-storage`, which sends parts of `S3_UPLOAD_PART_SIZE_MB` with `S3_UPLOAD_QUEUE_SIZE` in flight; a file smaller than one part is a single `PutObject`. Each write waits until the SDK has taken the bytes, so backpressure reaches the database reads: memory per export stays about part size × queue size (64 MiB by default) whatever the number of rows. Nothing is written to local disk.
- **Atomic publish.** The object exists only once `CompleteMultipartUpload` (or the `PutObject`) succeeds, so a download can never see a partial file. A retried export uploads again and replaces the object.
- **Failures and aborts.** On any failure, or a worker shutdown, the upload is aborted: `AbortMultipartUpload` frees the parts before the export is marked for retry or failed. If the worker dies before it can abort, the lifecycle rule (AWS) or MinIO itself removes the unfinished upload after a day. S3 throttling, timeouts and 5xx errors are transient and retried (export retry policy; the SDK also retries each request 3 times); `AccessDenied`, `NoSuchBucket`, invalid credentials and similar configuration errors fail the export at once (`s3-<ErrorName>` in the logs and dead letters).
- **Downloads** are `302` redirects to presigned GET URLs (see [download](#get-apiexportsiddownload)). The browser downloads straight from S3; the API handles only the checks and the redirect.
- **Cleanup.** Expiration (`DeleteObject` after a `HeadObject`, so a missing object is still reported as missing) and the orphan sweep (`ListObjectsV2` on `exports/`, page by page) work as with local files. S3 has no temporary objects to sweep.
- **Switching storage.** Files are not moved between storages: after a switch, completed exports whose files are in the other storage answer `410` until they expire.
- **AWS.** Create the bucket as in [S3 bucket](#s3-bucket), then set `S3_BUCKET`, `S3_REGION`, `S3_FORCE_PATH_STYLE=false`, and leave `S3_ENDPOINT` and the keys empty. Not run against AWS in this project.

## Running the application

The application connects to PostgreSQL and RabbitMQ on startup, so start the infrastructure first (`docker compose up -d --wait`) and apply migrations (`npm run migration:run`). If RabbitMQ is unreachable, the application still starts after waiting up to 5 seconds and keeps reconnecting in the background (see [Export job scheduling](#export-job-scheduling-rabbitmq)).

```bash
# development (watch mode)
npm run start:dev

# development (single run)
npm run start

# debug (watch mode, inspector enabled)
npm run start:debug
```

On startup the application logs:

```
[Bootstrap] Application is running on http://localhost:3000/api (development)
```

All HTTP routes go under the global `/api` prefix: `POST /api/exports` (see [Creating exports](#creating-exports)), plus `GET /api/exports/:id` and `GET /api/exports/:id/download` (see [Export status and download](#export-status-and-download)).

### Export Worker

The worker is a separate process (a NestJS application context without an HTTP server). It runs independently of the API, and any number of worker processes can run at once:

```bash
npm run start:worker        # single run (builds first)
npm run start:worker:dev    # watch mode
npm run start:worker:prod   # compiled build: node dist/workers/export-worker/main.js
```

Both `nest start` commands rebuild `dist/` (`deleteOutDir`). To run the API and the worker at the same time, run at most one of them in watch mode, or use `npm run build` and the `:prod` scripts. See [Export processing](#export-processing-worker) for what the worker does.

## Database migrations

The schema is managed **only** by TypeORM migrations in `src/database/migrations/`. `synchronize` is disabled and the application never changes the schema on startup. Run migrations explicitly (PostgreSQL must be running):

```bash
npm run migration:run       # apply pending migrations
npm run migration:revert    # revert the most recent migration
npm run migration:show      # list migrations ([X] = applied)
npm run migration:generate -- src/database/migrations/AddSomething  # diff entities vs. DB into a new migration
npm run migration:create -- src/database/migrations/AddSomething    # empty migration
```

The `migration:run/revert/show/generate` scripts build the project first and run the TypeORM CLI against the compiled DataSource (`dist/database/data-source.js`), which reads `.env`. Shell variables take precedence over `.env`, which is useful to target another database, e.g. `POSTGRES_DB=csv_export_test npm run migration:run`. Review generated migrations before committing them.

Migrations so far:

| Migration                              | Change                                                                                                                                                                                                                                                    |
| -------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `1798027396828-InitialSchema`          | `export_status_enum`, `customers`, `exports` and their indexes and constraints.                                                                                                                                                                           |
| `1798029439687-AddExportsDispatchedAt` | Adds the nullable `exports.dispatched_at` column (when the export job was published).                                                                                                                                                                     |
| `1798045000000-AddExportsExpiration`   | Sets `expires_at = completed_at + 24 hours` on older `Completed` exports that have none (not undone by revert), adds `CHK_exports_completed_expires_at` and the partial index `IDX_exports_completed_expires_at_id` (`expires_at, id`, `Completed` only). |

## Customer filtering

`CustomersModule` has no HTTP API. It exports `CustomersService` with one method, used by the Export Worker:

- `readBatchesByFilters(filters, batchSize)`: every matching customer, in `(created_at, id)` order, as an async iterator of batches of at most `batchSize` (`1`–`10000`) read with keyset pagination (one query per batch, only the exported columns selected). Filters are validated when it is called, and the queries run as the iterator is consumed.

| Filter          | Format       | Meaning                                                              |
| --------------- | ------------ | -------------------------------------------------------------------- |
| `country`       | string       | Exact, case-sensitive match. Must not be blank.                      |
| `firstName`     | string       | Case-insensitive partial match on `first_name`. Must not be blank.   |
| `lastName`      | string       | Case-insensitive partial match on `last_name`. Must not be blank.    |
| `createdAtFrom` | `YYYY-MM-DD` | Customers created on or after this day (00:00 UTC), inclusive.       |
| `createdAtTo`   | `YYYY-MM-DD` | Customers created on or before this day (whole day, UTC), inclusive. |

All filters are optional. Internally the date range is half-open (`created_at >= from AND created_at < to + 1 day`), so no rows are lost to timestamp precision. Malformed dates, impossible dates (e.g. `2026-02-30`), `createdAtFrom` later than `createdAtTo`, a blank country, first name or last name, or an out-of-range batch size throw `InvalidCustomerFiltersError`. All values are passed as SQL parameters.

`firstName` / `lastName` use `ILIKE '%value%'`, so `john` matches `John`, `JOHN` and `Johnny`. `%`, `_` and `\` in the value are escaped and match literally. Unlike `country`, these filters use no index: they are checked on the rows the `(country, created_at, id)` or `(created_at, id)` index yields, so a name filter on a large table without a narrowing country or date range reads the whole range.

## Creating exports

```http
POST /api/exports
X-User-Id: 6f1c2b9e-1111-4222-8333-444455556666
Idempotency-Key: abc-123
Content-Type: application/json

{ "filters": { "country": "Uzbekistan", "createdAtFrom": "2026-01-01", "createdAtTo": "2026-11-05" } }
```

Response `202 Accepted`:

```json
{ "id": "4433f732-68e1-4b49-8011-2a634937b2db", "status": "Pending" }
```

`id` is the export's UUID. The export is stored in PostgreSQL in the `Pending` state, and its job is published to RabbitMQ before the response is sent (see [Export job scheduling](#export-job-scheduling-rabbitmq)).

**Body.** `filters` is required and must be an object; every filter in it is optional (`{}` exports all customers) and follows the [customer filtering](#customer-filtering) rules. `null` means "not set". Unknown properties are rejected. `country`, `firstName` and `lastName` are at most 100 characters each.

**Normalization and hash.** `country`, `firstName` and `lastName` are trimmed (case is kept, so `john` and `John` are different filters for the idempotency check even though they match the same customers), absent and `null` filters are dropped, and dates are kept as validated `YYYY-MM-DD` values. The normalized filters are stored in `exports.filters` (JSONB). `exports.filters_hash` is the hex SHA-256 of their canonical JSON (keys sorted, no whitespace), so equivalent requests always produce the same hash.

**User identity (placeholder).** There is no authentication yet. The user is identified by the `X-User-Id` header, a UUID that is **not verified**. It is read only by the `CurrentUserId` decorator (`src/common/decorators/`), which will be replaced once authentication exists.

**Idempotency-Key.** Optional, scoped to the user, and guaranteed by the unique index on `(user_id, idempotency_key)`:

| Case                                                      | Result                                                    |
| --------------------------------------------------------- | --------------------------------------------------------- |
| No key                                                    | A new export on every request (not idempotent).           |
| New key                                                   | A new export, `202`.                                      |
| Same user, same key, same filters hash                    | The existing export (same `id`, current `status`), `202`. |
| Same user, same key, different filters hash               | `409 Conflict`; the existing export is unchanged.         |
| Different users, same key                                 | Independent exports.                                      |
| Blank, repeated, > 255 characters, or not printable ASCII | `400 Bad Request`.                                        |

Keys are case-sensitive. Creation is a single `INSERT ... ON CONFLICT (user_id, idempotency_key) DO NOTHING RETURNING` statement, so concurrent requests with the same key are serialized by PostgreSQL: exactly one export is created, and the other requests read it back and get `202` (same filters) or `409` (different filters).

**Errors.** `400` for an invalid body or header (validation messages are returned), `401` for a missing `X-User-Id`, `409` as above, `503` when the export job could not be published to RabbitMQ (see below). Unexpected errors (e.g. database failures) return a generic `500` without internal details; they are logged on the server.

## Export job scheduling (RabbitMQ)

Topology, declared by the application on every (re)connect:

| Kind     | Name                       | Properties                                       |
| -------- | -------------------------- | ------------------------------------------------ |
| Exchange | `exports`                  | `direct`, durable                                |
| Queue    | `exports.jobs`             | classic, durable, not exclusive, not auto-delete |
| Binding  | `exports` → `exports.jobs` | routing key `export.requested`                   |

The worker also uses retry queues (declared by the worker) and the dead-letter queue (declared by every process); see [Retries and dead-letter queue](#retries-and-dead-letter-queue).

Message: `{ "exportId": "<uuid>" }` (UTF-8 JSON), persistent (`deliveryMode` 2), `contentType: application/json`, `type: export.requested`, unique `messageId`. The message carries only the id; the worker reads the export from PostgreSQL.

**Publishing.** After the export row is committed, `POST /exports` publishes its job and waits for the broker's publisher confirm. Messages are `mandatory`, so an unroutable message is an error, not silently dropped. On success `exports.dispatched_at` is set and `202` is returned. The publish and the `dispatched_at` update run in one transaction that holds the export's row lock, so an export's job is published once even when requests race:

| Case                                                              | Publishes?                                      |
| ----------------------------------------------------------------- | ----------------------------------------------- |
| New export (with or without a key)                                | Yes                                             |
| Replay (same key and filters), export already dispatched          | No                                              |
| Replay, export still Pending and never dispatched (earlier `503`) | Yes, once (concurrent replays wait on the lock) |
| `409` (same key, different filters), `400`, `401`                 | No                                              |

**When RabbitMQ is unavailable** (no connection, no confirm within `RABBITMQ_PUBLISH_TIMEOUT_MS`, rejected or unroutable message), the export stays in PostgreSQL as `Pending` with `dispatched_at = NULL`, and the request gets `503 Service Unavailable`. It is not left there:

- Retrying the request with the same `Idempotency-Key` returns the same export and publishes it if it is still undispatched.
- A background task in the API (every `EXPORT_DISPATCH_RETRY_INTERVAL_MS`) publishes Pending exports that are older than 5 seconds and have no `dispatched_at`, up to 100 per run. Exports locked by another request or API instance are skipped.

A request **without** an `Idempotency-Key` that got `503` should not simply be retried: the first export is still published by the background task, so a retry creates a second export.

**Connection handling.** The application starts even if RabbitMQ is down: it waits up to 5 seconds for the first connection, then reconnects in the background with exponential backoff (1 s to 30 s, unlimited retries). While disconnected, publishing fails immediately (`503`). A channel that closes unexpectedly, a consumer cancelled by the broker, or an unroutable message (for example, the queue was deleted) makes the application reconnect, which declares the topology again. On shutdown the application stops consuming, waits up to 10 seconds for messages being handled, and closes the channels and the connection.

**Consumer.** Only the Export Worker consumes `exports.jobs`, with manual acknowledgements and prefetch `RABBITMQ_PREFETCH` (see below). The API has no consumer.

## Export processing (worker)

For each job the worker runs these steps:

1. **Claim.** One statement, `UPDATE exports SET status = 'Processing', started_at = now(), attempts = attempts + 1 … WHERE id = $1 AND status = 'Pending' RETURNING …`. If it matches nothing, nothing changes (`attempts` included). An export that is already `Processing` (another delivery is handling it), `Completed` or `Expired` is skipped and the job acknowledged. A missing export, and one that is already `Failed`, get a dead letter first (see [Retries and dead-letter queue](#retries-and-dead-letter-queue)).
2. **Stream** the customers that match the stored filters into a storage upload: an S3 multipart upload of `exports/<exportId>.csv` (see [S3 storage](#s3-storage)), or with local storage a temporary file, `EXPORT_FILES_DIR/<exportId>.csv.<uuid>.tmp`. There is no size limit, and memory use does not depend on the number of rows (see [Streaming](#streaming-large-exports)).
3. **Publish** the complete file: complete the multipart upload (the object exists only from then on), or rename the temporary file to `EXPORT_FILES_DIR/<exportId>.csv`. Either way a file under its final key is always complete.
4. **Complete.** `Processing -> Completed` with `file_key = '<exportId>.csv'` (a key, not a path), `total_records` and `processed_records` (both equal to the number of rows in the file), `completed_at = now()` and `expires_at = now() + interval '24 hours'` (see [Expiration and cleanup](#expiration-and-cleanup)).

**CSV format.** Columns `id,first_name,last_name,email,country,created_at` (ISO 8601, UTC, millisecond precision). There is one header row, also when the export is empty. The format is RFC 4180 (quotes where needed, also around a lone CR or LF, with doubled inner quotes and CRLF line endings), UTF-8 without a BOM. Values starting with `=`, `+`, `-`, `@`, tab or CR get a `'` prefix to protect against formula injection. The output is produced by `csv-stringify`.

### Streaming large exports

```text
PostgreSQL --keyset pages--> Readable (customer batches)
           --> CustomerCsvTransform (csv-stringify) --> CsvFileWriter --> temporary file
```

- **Keyset pagination.** Each batch is one query: `WHERE <filters> AND (created_at, id) > ($cursorCreatedAt, $cursorId) ORDER BY created_at, id LIMIT EXPORT_BATCH_SIZE`. The cursor is the last row's `created_at` (as exact text with microseconds, because a JavaScript `Date` would drop them) and `id`. The row comparison is lexicographic, so rows that share a timestamp are neither skipped nor repeated. PostgreSQL resolves it as an index condition on `IDX_customers_created_at_id`, or on `IDX_customers_country_created_at_id` when a country filter is set, without OFFSET or a sort. Each query is a short statement of its own, and no transaction stays open during the export. Only the exported columns are selected.
- **Streams.** The stages are joined with `stream.pipeline`. All buffers hold one item, so backpressure from the disk reaches the database reader, which fetches at most about two batches ahead. Memory is bounded by a few batches, whatever the export size. An error or abort in any stage destroys every stream, so no further batch is read. The temporary file is then closed and deleted, and the export becomes `Failed`. A successful pipeline ends with `fsync` and close before the rename.
- **Progress.** On claim, `processed_records` starts at `0`. While streaming, it is set to the number of rows **written to the file**, at most once per second. On `Completed` it equals `total_records`, the number of rows in the file. No `COUNT(*)` is run, so `total_records` is unknown (`NULL`) until the export completes. A `Failed` export keeps the last progress value, and its file is deleted. The progress update applies only to the run that claimed the export: if the export has left that run's `Processing` state, the run stops.
- **Consistency.** Batches are separate statements under READ COMMITTED, not one snapshot. A customer inserted or updated during an export is included only if its `(created_at, id)` is still ahead of the cursor and it matches the filters when its batch is read. A row is never exported twice unless its `created_at` is moved forward past the cursor during the export.

Measured on 2 050 085 rows (2M in one country) with the default batch size: about 125 000 rows/s (a 2M-row export took 15 s and made a 241 MB file). After a forced GC, the live heap stayed at 28.5–29.4 MB for both 50 000 and 2 000 000 rows, and a 2M-row export completed with `--max-old-space-size=48`.

**Duplicates and concurrency.** RabbitMQ can deliver a job more than once. PostgreSQL state decides what happens, not the message id. The claim is a conditional update on one row, so concurrent deliveries of the same export are serialized by the row lock, in one worker or across several. Exactly one of them moves it to `Processing`, and the others match nothing and skip. The `Completed` and `Failed` updates also require `status = 'Processing'` and the `attempts` value of the claim, so they never overwrite another state.

**Failures.** An error after the claim is classified. A transient error with attempts left moves the export `Processing -> Pending` and schedules a delayed retry. Any other error, and a transient error on the last attempt, moves it `Processing -> Failed`. `error_message` then holds a short message that is safe to show users, never a stack trace or database detail. The error itself is logged with the export id and a reason code. A file that was already written is deleted.

**Acknowledgement.** A message is acknowledged only after its outcome is durable: committed in PostgreSQL and, where the outcome needs a retry or dead-letter message, that message confirmed by the broker. If such a publish is not confirmed, the message is requeued instead (see [Retries and dead-letter queue](#retries-and-dead-letter-queue)). The worker drops no message: invalid messages go to the dead-letter queue.

**Graceful shutdown** (SIGINT/SIGTERM) happens in this order:

1. The worker stops consuming, so no new jobs arrive.
2. It waits up to `RABBITMQ_SHUTDOWN_TIMEOUT_MS` for jobs in progress.
3. It aborts jobs that are still running. They stop at the next step boundary. An interruption is a transient failure: the export goes back to `Pending`, a delayed retry is published and confirmed, and the job is acknowledged, with up to 10 more seconds for this. The interrupted run counts as an attempt; on the last attempt the export becomes `Failed`. A job whose CSV file is already complete is not interrupted: it is recorded as `Completed`.
4. It closes the consumer channels (after their acks), then the RabbitMQ connection, then PostgreSQL.

**Known limitations.** An export whose worker crashed after the claim, or whose outcome could not be recorded, stays `Processing`; redelivered jobs for it are skipped. Nothing recovers these exports yet. A file (or a `*.tmp` file, if the process is killed while streaming) can be left behind if the process stops before recording the outcome; the cleanup deletes it once the export is no longer `Processing` (see [Leftover files](#leftover-files)).

## Retries and dead-letter queue

PostgreSQL decides what happens to every delivery; RabbitMQ delays and delivers.

### Topology

| Kind     | Name                                    | Properties                                                                                                                                                                                                                                              |
| -------- | --------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Exchange | `exports.retry`                         | `direct`, durable                                                                                                                                                                                                                                       |
| Queue    | `exports.retry.<delay>ms`               | **quorum**, durable, one per distinct retry delay, no consumers. `x-message-ttl = <delay>`, `x-dead-letter-exchange = exports`, `x-dead-letter-routing-key = export.requested`, `x-dead-letter-strategy = at-least-once`, `x-overflow = reject-publish` |
| Binding  | `exports.retry` → `exports.retry.<d>ms` | routing key `retry.<d>ms`                                                                                                                                                                                                                               |
| Exchange | `exports.dlx`                           | `direct`, durable                                                                                                                                                                                                                                       |
| Queue    | `exports.dead`                          | classic, durable, no TTL, no dead-letter exchange: messages stay until an operator removes them                                                                                                                                                         |
| Binding  | `exports.dlx` → `exports.dead`          | routing key `export.dead`                                                                                                                                                                                                                               |

With the defaults the retry queues are `exports.retry.5000ms` and `exports.retry.10000ms`.

- **Delays.** A retry is published to the queue of its delay. When the TTL ends, RabbitMQ dead-letters it back to `exports.jobs` through `exports` / `export.requested`. All messages in a retry queue have the same TTL, so they expire in arrival order. No worker sleeps or holds a message while waiting, and retries survive worker and broker restarts.
- **Queue types.** Quorum queues make the move back to `exports.jobs` at-least-once: RabbitMQ removes the message only after `exports.jobs` has accepted it. Dead-lettering from a classic queue is at-most-once. This was verified on RabbitMQ 4.4.2: the arguments were accepted and a 300 ms retry returned after about 310 ms, persistent, with its headers. The dead-letter queue is classic, because a quorum queue's default delivery limit would drop a message after 20 requeues ("Get messages" in the UI).
- **Changing the delays.** The delay is part of the queue name, so changing the retry settings declares new queues instead of conflicting with the arguments of the old ones. Old queues drain into `exports.jobs` by themselves; delete them once they are empty.
- **`exports.jobs` is unchanged.** It has no dead-letter exchange: adding one would change its arguments, and an existing queue would refuse the declaration (`PRECONDITION_FAILED`). The worker publishes dead letters itself, with publisher confirms.
- **No loops.** Retry queues lead only to `exports.jobs`. Nothing consumes `exports.dead`, and it leads nowhere. Only the worker publishes into a retry queue, and only within the limits below.

### Retry policy

- **Backoff.** Retry `n` (after attempt `n`) waits `min(EXPORT_RETRY_BASE_DELAY_MS × 2^(n−1), EXPORT_RETRY_MAX_DELAY_MS)`, without jitter. With the defaults (6 attempts = 5 retries) the waits are 5 s, 10 s, 20 s, 40 s and 80 s.
- **Attempts.** At most `EXPORT_MAX_ATTEMPTS` processing attempts per export. An attempt is a successful claim (`Pending -> Processing`, `attempts = attempts + 1`). `exports.attempts` is the only attempt counter, and every retry decision uses it. RabbitMQ's `redelivered` flag and `x-death` header are logged, never counted. A delivery that does not claim the export (already `Processing`, `Completed`, `Failed`, `Expired`, missing) never changes `attempts`.
- **Classification**, conservative and explicit (`export-failure.classifier.ts`):
  - **transient** (retried while attempts are left):
    - PostgreSQL SQLSTATE class `08`, `40001`, `40P01`, `53000`, `53100`, `53200`, `53300`, `55P03`, `57014`, `57P01`–`57P03`, `58000`, `58030`, plus the pg driver's "Connection terminated" / connect-timeout errors
    - network errors `ECONNREFUSED`, `ECONNRESET`, `ECONNABORTED`, `ETIMEDOUT`, `EPIPE`, `EHOSTUNREACH`, `ENETUNREACH`, `ENETDOWN`, `EAI_AGAIN`
    - file-system errors `EBUSY`, `EAGAIN`, `EMFILE`, `ENFILE`, `ENOSPC`, `EIO`, `EPERM` (a locked file on Windows)
    - a shutdown interruption

    The error's `cause` chain, TypeORM's `driverError` and `AggregateError`s are searched.

  - **permanent**: invalid stored filters and other known processing errors. They are never retried.
  - **unclassified**: anything else, e.g. a SQL syntax or constraint error, `EACCES`, an invalid file key, a programming error. It is never retried (the safe default: an unknown error cannot loop) and is reported separately in the dead-letter queue.
- **Transitions.** A transient failure with attempts left moves the export `Processing -> Pending`. This update is fenced like `Completed` and `Failed` (`WHERE status = 'Processing' AND attempts = <claimed>`), so a stale run cannot touch a newer one. `attempts` stays as it is, counters and the error message are cleared, and `dispatched_at` stays set, so the API's dispatch task does not republish the export. The next claim counts the next attempt. A transient failure on the last attempt moves the export `Processing -> Failed` with "The export could not be generated after N attempts because of a temporary error."

### Message lifecycle

Every delivery of `exports.jobs` ends in exactly one ack or requeue. A retry or dead letter is **published and confirmed before the original is acknowledged**:

| Case                                                    | PostgreSQL                          | Published before the ack                         |
| ------------------------------------------------------- | ----------------------------------- | ------------------------------------------------ |
| Completed                                               | `Processing -> Completed`           | –                                                |
| Already `Processing`, `Completed`, `Expired`            | unchanged                           | –                                                |
| Transient failure, attempts left                        | `Processing -> Pending`             | retry (delay of attempt `n`)                     |
| Transient failure on the last attempt                   | `Processing -> Failed`              | dead letter `attempts-exhausted`                 |
| Permanent / unclassified failure                        | `Processing -> Failed`              | dead letter `permanent` / `unclassified`         |
| Already `Failed` (redelivery or duplicate)              | unchanged (no claim, no CSV)        | dead letter again, same key, `x-recovered: true` |
| Export does not exist                                   | –                                   | dead letter `missing`                            |
| Invalid message body                                    | –                                   | dead letter `malformed` (original bytes)         |
| Claim failed (PostgreSQL unavailable), retries left     | unchanged (`attempts` too)          | retry with `x-claim-retries` + 1                 |
| Claim failed `EXPORT_MAX_ATTEMPTS − 1` times already    | unchanged: export stays **Pending** | dead letter `claim-unavailable`                  |
| Outcome could not be recorded (export stays Processing) | unchanged                           | delayed copy (later: skipped while Processing)   |

- **Publish not confirmed** (no connection, nack, unroutable, `RABBITMQ_PUBLISH_TIMEOUT_MS`): the original is **not** acknowledged. It is requeued (nack with requeue) or, if the channel is gone, redelivered by RabbitMQ.
  - After a failed retry publish the export is already `Pending`, so the redelivery claims it immediately. Each such round costs one attempt, so this stays bounded by `EXPORT_MAX_ATTEMPTS`.
  - After a failed dead-letter publish the export is already `Failed`, so the redelivery publishes its dead letter again (the recovery path), without changing the row, generating a CSV or counting an attempt. Nothing is ever dropped, so the number of rounds is not capped. Their rate is bounded by the confirm timeout or by the reconnect backoff, and each failure is logged as an error.
- **Claim retries** (PostgreSQL unavailable before the export could be claimed) are counted in the message header `x-claim-retries`, never in `attempts`, because no processing happened. They use the same limit and backoff. After the last one the job goes to the dead-letter queue as `claim-unavailable` and the export **stays `Pending`** with `dispatched_at` set. Nothing republishes it automatically; an operator replays it (below).
- **Duplicates** are harmless. PostgreSQL serializes claims, so a `Pending` export is claimed by exactly one delivery. Completed and Expired exports are never generated again. A `Failed` export is never restarted; at most its dead letter is published once more under the same key.

### Dead letters

The dead letter's body is the original message body, byte for byte (`{"exportId":"<uuid>"}`, or whatever invalid bytes arrived). The metadata is in headers and contains no customer data, CSV content, error text, path or stack trace:

| Header                                                                                    | Value                                                                                                                          |
| ----------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `x-export-id`                                                                             | Export id (absent for an unparseable body)                                                                                     |
| `x-failure-category`                                                                      | `permanent`, `attempts-exhausted`, `unclassified`, `malformed`, `missing`, `claim-unavailable`, `outcome-unrecorded`           |
| `x-failure-reason`                                                                        | Safe code, e.g. `invalid-filters`, `pg-57P01`, `fs-EBUSY`, `interrupted`, `unclassified-error`, `invalid-message`, `recovered` |
| `x-attempts`                                                                              | `exports.attempts` when known                                                                                                  |
| `x-claim-retries`                                                                         | Claim retries, when there were any                                                                                             |
| `x-failed-at`                                                                             | ISO 8601 timestamp                                                                                                             |
| `x-dlq-key` (= `messageId`)                                                               | Deterministic key, e.g. `dlq:<exportId>:attempt-3`, `dlq:<exportId>:missing`, `dlq:malformed:<messageId>`                      |
| `x-recovered`                                                                             | `true` when published again for an export already `Failed`                                                                     |
| `x-original-exchange`, `x-original-routing-key`, `x-original-message-id`, `x-redelivered` | Where the job came from                                                                                                        |

A dead letter can occasionally be published twice (see below). Copies have the same `x-dlq-key`, so treat them as one.

**Inspecting the DLQ.**

- **Management UI:** http://localhost:15672 → Queues → `exports.dead` → _Get messages_. Choose _Ack mode: Nack message requeue true_ to leave the messages in the queue.
- **HTTP API:**

  ```bash
  curl -u "$RABBITMQ_USER:$RABBITMQ_PASSWORD" -H 'content-type: application/json' \
    -X POST http://127.0.0.1:15672/api/queues/%2F/exports.dead/get \
    -d '{"count":10,"ackmode":"ack_requeue_true","encoding":"auto"}'
  ```

- **Message count only:** `docker compose exec rabbitmq rabbitmqctl list_queues name messages`.

**Replaying** is manual. No automatic replay exists, by design.

- A `claim-unavailable` or `missing` job can be republished unchanged to exchange `exports` with routing key `export.requested`, for example with _Move messages_ (shovel) in the UI. The claim then decides as usual.
- Republishing the job of a `Failed` export only records its dead letter again. Running it again needs a deliberate database change first.

### Known crash windows and limitations

No exactly-once processing is claimed. Without an outbox (O1) these windows remain:

- **Crash after `Processing -> Pending`, before the retry is confirmed.** The unacknowledged original is redelivered and claims the export at once, without the delay. The attempt still counts.
- **Retry confirmed, ack lost** (crash or channel loss). The original and the retry both exist; whichever claims first wins and the other is skipped. If that run fails transiently again, the second message can claim early. The attempt limit holds; the delay may not.
- **Dead letter confirmed, ack lost.** The redelivery publishes the dead letter again with the same `x-dlq-key`, which gives a duplicate, never a loss.
- **Crash after the claim, during streaming, or before `Completed` / `Failed` / `Pending` is committed.** The export stays `Processing`, and redeliveries skip it. This is **not solved yet** (no stuck-export recovery).
- **PostgreSQL unavailable for longer than the claim retries** (with the defaults 5 s + 10 s). Queued jobs go to the dead-letter queue as `claim-unavailable` and their exports stay `Pending` until an operator replays them.
- **Two copies of the same dead letter published at the same moment** (prefetch > 1 and a duplicate delivery) share one `messageId`, so if the dead-letter route were missing, only one of the two publishes would see the broker's "unroutable" return. The topology is declared on every connect, so this needs a queue deleted at runtime as well.
- **A message that never reaches `exports.jobs`** (the API's dual write) is not handled by the worker. The API's dispatch-retry task still covers undispatched exports.

## Expiration and cleanup

A completed export can be downloaded for **24 hours after it was completed**. After that its file is deleted and its status becomes `Expired`.

With S3 storage, four layers enforce this, each a backstop for the one before:

| Layer                  | What it does                                                                                                        | When                                         |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------- | -------------------------------------------- |
| API check              | `GET /download` answers `410` once `expires_at <= now()` (PostgreSQL clock); no new URL is signed.                  | From the exact moment of expiry              |
| Presigned URL lifetime | A URL lives `S3_PRESIGNED_URL_TTL_SECONDS` (5 min) at most and never past `expires_at`; S3 then refuses it (`403`). | A URL issued just before expiry dies with it |
| Cleanup task (worker)  | Deletes the object and marks the export `Expired`.                                                                  | Within `EXPORT_CLEANUP_INTERVAL_MS` (1 min)  |
| Bucket lifecycle rule  | Deletes any `exports/` object 2 days after it was written, whatever the application did.                            | Backstop (S3 lifecycle works in whole days)  |

Unfinished multipart uploads are aborted by the worker when an export fails or is interrupted; those of a crashed worker are removed by the lifecycle rule (AWS) or by MinIO itself after 24 hours. The application does not list them: that would need an extra permission (`s3:ListBucketMultipartUploads`) for something the storage already does.

**Expiration time.** The worker's `Processing -> Completed` update sets `completed_at = now()` and `expires_at = now() + interval '24 hours'` in the same statement. Both come from the same PostgreSQL transaction timestamp, so they always differ by exactly 24 hours, counted from the commit of `Completed`, not from creation or the start of processing. That update only matches the processing run's own `Processing` state (status and `attempts`), so a repeated or late completion cannot change or extend an expiration, and `Failed` exports never get one. A check constraint (`CHK_exports_completed_expires_at`) makes sure every `Completed` export has an `expires_at`.

**Downloads** are allowed only while `expires_at > now()`, evaluated by PostgreSQL when the request is checked. An export is refused (`410`) from the moment it expires, even if the cleanup has not run yet. The cleanup only removes the file and records `Expired`.

**Cleanup task.** The worker process runs it (the API never deletes files), starting once the application is initialized and then every `EXPORT_CLEANUP_INTERVAL_MS` (default 60 s) after the previous run ends. Each run:

1. Reads the ids of `Completed` exports with `expires_at <= now()` in `(expires_at, id)` keyset batches of `EXPORT_CLEANUP_BATCH_SIZE`, using the partial index `IDX_exports_completed_expires_at_id` (only `Completed` rows are indexed). Nothing is loaded as a whole and no lock is taken by this read.
2. Handles each export in its own short transaction: it locks the row if it is still `Completed` and expired (`FOR UPDATE SKIP LOCKED`), deletes the file, and sets `Expired`. Deleting one file is the only file system work done while the lock is held, and the transaction ends right after it.

| File deletion                                           | Result                                                                                       |
| ------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| Deleted                                                 | `Expired`.                                                                                   |
| File already missing (`ENOENT`) or no `file_key`        | `Expired` (logged as a warning).                                                             |
| Any other error (permissions, file locked by a program) | Stays `Completed`, file kept, error logged. The next run tries again (downloads stay `410`). |

Failed deletions are classified like processing failures. A transient one (S3 throttling, a timeout or 5xx error, a busy file) is logged as a warning on each run. A permanent one (S3 `AccessDenied`, a 403, invalid credentials) will not go away by retrying, so it is logged **once per export as an error**, then at debug level; the run summary still counts it every run. Deletion is retried every run either way, so it succeeds as soon as the cause is fixed. S3 requests time out after 5 s without a connection or 30 s without any data, so a stalled storage cannot hold a cleanup transaction's row lock for long.

**Repeating and recovery.** Every step can run again safely:

- If the process stops after deleting a file but before the commit, the transaction rolls back and the export stays `Completed`. The next run finds the file missing and sets `Expired`.
- A file that cannot be deleted does not block the other exports. The keyset moves past it, so a run never loops on it, and later runs retry it.
- A database error (for example, PostgreSQL unavailable) ends the run and is logged. The next run starts over.
- Several worker processes may run the cleanup at once. A row locked by one is skipped by the others, so no export is handled twice at the same time. Set `EXPORT_CLEANUP_ENABLED=false` to keep it out of some processes.
- On shutdown, the task stops between two exports and the worker waits for the run to end before closing PostgreSQL.

**Downloads in progress.** A download that started before the expiration keeps its open file handle and finishes. On Linux and macOS the deleted file stays readable through the open handle. On Windows, Node opens files with `FILE_SHARE_DELETE`, and deleting an open file works the same way (tested on Windows 11 with Node 24: the name disappears and the reader receives every byte). A file kept open by another program can make the deletion fail, which is retried as described above.

**Logs.** Each run logs its duration and counts: expired exports found, marked `Expired`, files deleted, files already missing, failed deletions, skipped (locked or already handled), and leftover files deleted. Runs that find nothing log at debug level. Each export moved to `Expired` is logged with its id. Logs never contain customer data or filters.

### Leftover files

At most every 15 minutes, a run also scans the storage for files an interrupted worker may have left behind: `EXPORT_FILES_DIR` as a stream, or the bucket's `exports/` prefix page by page (`ListObjectsV2`, 1,000 keys a page; the age is the object's `LastModified`), never as a whole listing. S3 has no temporary objects, so there only `<exportId>.csv` objects of `Failed` and `Expired` exports are candidates. Only names this application creates are considered: `<exportId>.csv.<uuid>.tmp` and `<exportId>.csv`, with lower-case UUIDs. A file is deleted only when all of these are true:

- It has not been modified for `EXPORT_ORPHAN_FILE_MIN_AGE_MS` (default 1 hour). An export that is being written updates its file with every batch.
- Its export exists in this database. Files of unknown exports are left alone, in case the directory is shared.
- For a `*.tmp` file: the export is not `Processing`, the only state in which a worker writes one. For a `<exportId>.csv` file: the export is `Failed` or `Expired`. Files of `Pending`, `Processing` and `Completed` exports are never touched.
- The export's row lock is held while the file is deleted, so the worker cannot claim or complete the export during the deletion.

Directories, other names and anything outside `EXPORT_FILES_DIR` are never deleted. Nothing is ever deleted recursively.

**Known limitations.** A temporary file of an export stuck in `Processing` (a crashed worker) is kept until stuck-export recovery moves it out of `Processing`. `GET /api/exports/:id` shows the stored status, so a `Completed` export past its `expires_at` is shown as `Completed` (with its past `expiresAt`) until the next cleanup run, which is at most about `EXPORT_CLEANUP_INTERVAL_MS` later. Its download is refused already.

## Export status and download

Both endpoints need the `X-User-Id` header and only return the caller's own exports.

> **`X-User-Id` is an unverified development placeholder, not authentication.** Any client can send any UUID and act as that user. It must be replaced with real authentication before the API is exposed to anyone.

Common rules:

| Case                                                      | Response                                                        |
| --------------------------------------------------------- | --------------------------------------------------------------- |
| `X-User-Id` missing                                       | `401`                                                           |
| `X-User-Id` not a UUID, or sent twice                     | `400`                                                           |
| `:id` not a UUID                                          | `400` `"id must be a UUID."`                                    |
| No such export, **or the export belongs to another user** | `404` `"Export not found."` (the same response in both cases)   |
| Unexpected error (e.g. database unavailable)              | `500` `"Internal server error"`, details only in the server log |

Error bodies have the usual NestJS shape: `{ "message": "...", "error": "...", "statusCode": 404 }`. Neither endpoint changes the export: they are read only.

### GET /api/exports/:id

```http
GET /api/exports/4433f732-68e1-4b49-8011-2a634937b2db
X-User-Id: 6f1c2b9e-1111-4222-8333-444455556666
```

`200 OK`:

```json
{
  "id": "4433f732-68e1-4b49-8011-2a634937b2db",
  "status": "Completed",
  "totalRecords": 150000,
  "processedRecords": 150000,
  "errorMessage": null,
  "createdAt": "2026-12-23T13:29:34.626Z",
  "completedAt": "2026-12-23T13:29:38.357Z",
  "expiresAt": null
}
```

| Field              | Meaning                                                                                                                                                                                |
| ------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `status`           | `Pending`, `Processing`, `Completed`, `Failed` or `Expired`, exactly as stored.                                                                                                        |
| `totalRecords`     | Rows in the CSV file. Set when the export is `Completed`; `null` before that, and for `Failed` exports.                                                                                |
| `processedRecords` | Rows written so far: `null` while `Pending`, `0` when processing starts, growing while `Processing`, equal to `totalRecords` when `Completed`. A `Failed` export keeps its last value. |
| `errorMessage`     | A short, user-safe reason when `Failed`; otherwise `null`. Never a stack trace or internal detail.                                                                                     |
| `createdAt`        | ISO 8601 (UTC).                                                                                                                                                                        |
| `completedAt`      | ISO 8601 (UTC), or `null` if not completed.                                                                                                                                            |
| `expiresAt`        | When the file stops being downloadable: `completedAt` + 24 hours. `null` until the export is `Completed`, and always `null` for `Failed` exports.                                      |

The counters are BIGINT in PostgreSQL and are returned as JSON numbers. A row count always fits in a safe JavaScript integer (2^53 − 1); a stored value above that is treated as corrupt data (`500`), never rounded. The response never includes the user id, filters, idempotency key, file key, file path or attempt counter.

### GET /api/exports/:id/download

```http
GET /api/exports/4433f732-68e1-4b49-8011-2a634937b2db/download
X-User-Id: 6f1c2b9e-1111-4222-8333-444455556666
```

With S3 storage: `302 Found` to a presigned GET URL of the object, valid for `S3_PRESIGNED_URL_TTL_SECONDS` (default 5 minutes) and never past `expires_at`. The storage serves the file and sets `Content-Type: text/csv; charset=utf-8`, `Content-Disposition: attachment; filename="export-<id>.csv"` and `Cache-Control: private, no-store`; the API never streams it:

```http
HTTP/1.1 302 Found
Location: http://127.0.0.1:9000/csv-exports/exports/4433f732-68e1-4b49-8011-2a634937b2db.csv?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires=300&...
Cache-Control: private, no-store
```

With local storage: `200 OK`, with the CSV file as the body (see [CSV format](#export-processing-worker)):

```http
Content-Type: text/csv; charset=utf-8
Content-Disposition: attachment; filename="export-4433f732-68e1-4b49-8011-2a634937b2db.csv"
Content-Length: 18237
Cache-Control: private, no-store
X-Content-Type-Options: nosniff
```

```bash
# -L follows the redirect to the storage (S3); -OJ saves under the sent name.
curl -fLOJ -H 'X-User-Id: 6f1c2b9e-1111-4222-8333-444455556666' \
  http://localhost:3000/api/exports/4433f732-68e1-4b49-8011-2a634937b2db/download
```

| Export state                                                   | Response                                                                          |
| -------------------------------------------------------------- | --------------------------------------------------------------------------------- |
| `Completed`, file present, `expires_at` in the future          | `302` to a presigned URL (S3), or `200` with the file (local)                     |
| `Pending` or `Processing`                                      | `409 Conflict` `"The export is not ready for download yet (status: Processing)."` |
| `Failed`                                                       | `409 Conflict` `"The export failed and has no file to download."`                 |
| `Expired`, or `Completed` with `expires_at` now or in the past | `410 Gone` `"The export has expired."` (also before the cleanup has run)          |
| `Completed` but the file is missing                            | `410 Gone` `"The export file is no longer available."` (logged as a warning)      |

How the file is served:

- **Resolution.** The file is found by the export's stored `file_key` (`<uuid>.csv`, validated again before use): the object `exports/<file_key>` (S3) or the file in `EXPORT_FILES_DIR` (local). Nothing from the request becomes part of a path or object key: `:id` must be a UUID and is only used to look up the export row, together with the user id. Paths and object keys are never returned (except inside the signed URL of the user's own export).
- **Checks first.** Ownership, status, expiration and file existence (S3: `HeadObject`; local: the file is opened) are checked before anything is sent. Each of these failures is therefore a normal error response.
- **Presigned URL (S3).** Signed with the application's credentials for this one object and `GET` only; the bucket stays private. A URL obtained shortly before `expires_at` expires with the export.
- **Streaming (local).** The file is piped to the response with `stream.pipeline`, in 64 KiB chunks. It is never read into memory as a whole. When the client reads slowly, file reads pause (backpressure). `Content-Length` is the file size.
- **Disconnects and read errors.** If the client disconnects, or reading fails after the response has started, both streams are destroyed and the file is closed. The client sees a connection closed before `Content-Length` bytes arrived. The error is logged, and no second response is attempted.
- **Expiration.** `expires_at > now()` is evaluated by PostgreSQL, the same clock the cleanup uses. An export past its `expires_at` is refused immediately and stays `Completed` until the next cleanup run marks it `Expired` (see [Expiration and cleanup](#expiration-and-cleanup)).
- **No side effects.** A download never changes the export.

### Why there is no Redis

An earlier version used Redis as a cache of `GET /api/exports/:id` responses. It was removed because it saved nothing: the ownership check is a PostgreSQL primary-key lookup either way, so a cache hit cost two round trips (PostgreSQL + Redis) instead of the one it replaced, the worker had to invalidate entries on every state change and progress update, and statuses could be up to 30 s stale. Status is now one query that checks the id and the owner together and always returns the current state.

Coordination (claiming, dispatch, cleanup) has always used PostgreSQL row locks. If rate limits shared by several API instances are needed later, that is the point to reintroduce Redis, as a separate feature.

## Build

```bash
npm run build       # compiles src/ into dist/
npm run start:prod  # runs the compiled build (node dist/main.js)
```

## Code quality

```bash
npm run lint          # ESLint (type-aware)
npm run lint:fix      # ESLint with auto-fix
npm run format        # Prettier: format all files
npm run format:check  # Prettier: check formatting without writing
npm run typecheck     # TypeScript type check without emitting
npm run test:e2e      # integration tests (builds first; needs PostgreSQL and RabbitMQ)
```

`npm run test:e2e` runs the tests in `test/` with the built-in Node.js test runner against the compiled build:

- `core-flows.test.mjs`: filter normalization, validation and hash; CSV encoding (RFC 4180 quoting, header, formula injection); keyset pagination across equal and sub-millisecond timestamps and inclusive date bounds; idempotent creation (replay, 409, per-user keys, 20 concurrent requests, 503 then replay) with an in-memory publisher; and the HTTP layer (header and body validation, owner-only status and download, download headers). Database `EXPORT_CORE_TEST_DATABASE` (default `csv_export_core_test`).
- `expiration-cleanup.test.mjs`: expiration, download and cleanup. Database `EXPORT_TEST_DATABASE` (default `csv_export_p09_test`).
- `s3-storage.test.mjs`: S3 storage against the MinIO bucket from `.env` (`S3_*`, the application user): an upload is invisible until completed; a 12 MiB multipart upload (5 MiB parts) arrives byte-identical; aborting a multipart upload leaves no object and no parts; a failing upload rejects `write()` instead of hanging and is classified permanent; presigned URL headers, lifetime (capped by `expires_at`) and public endpoint; delete, listing and the orphan age check; key validation; S3 error classification; settings validation; `StorageModule` with `STORAGE_DRIVER=s3`; and one export end to end (worker → S3 → presigned download → expiration cleanup). 24-hour lifecycle: a presigned URL stops working when its export expires; the API refuses before the cleanup runs; an interrupted cleanup is finished by the next run; leftover objects of `Failed`/`Expired` exports are swept and nothing else; a permanent delete failure keeps the export, is retried and logged once, a transient one is a warning; the bucket lifecycle rule. `MINIO_ROOT_*` is used only to inspect unfinished multipart uploads. Database `EXPORT_S3_TEST_DATABASE` (default `csv_export_p16_test`).
- `retry-dlq.test.mjs`: retry policy and configuration, failure classification, the retry and dead-letter topology on the real broker (exchanges, quorum queue arguments, bindings, idempotent declaration), measured retry delays (TTL), and a complete worker (RabbitMQ connection, consumer, processor) with injected failures. It covers:
  - success; transient → retry → success; exhausted attempts; permanent and unclassified failures
  - malformed messages; unknown exports
  - PostgreSQL unavailable at the claim; an outcome that cannot be recorded
  - concurrent and duplicate deliveries; final states
  - acknowledgement only after a confirmed publish (requeue on failure, dead-letter recovery on redelivery)
  - a lost connection; shutdown interruption; restart with retries waiting
  - fenced database transitions

  Database `EXPORT_RETRY_TEST_DATABASE` (default `csv_export_p11_test`).

All suites use the PostgreSQL server from `.env` but their own database, which is dropped and created again with the migrations on every run, and dropped at the end (`EXPORT_TEST_KEEP_DATABASE=true` keeps it). The user needs permission to create databases. Export files go to a temporary directory, except in the S3 suite (MinIO; every object it writes is deleted at the end). Only the retry suite uses RabbitMQ; only the S3 suite uses MinIO.

The retry tests need the RabbitMQ server from Docker Compose, with its management plugin (`RABBITMQ_*` and `RABBITMQ_MANAGEMENT_PORT` from `.env`). They create their own virtual host, `RABBITMQ_TEST_VHOST` (default `p11_test`), through the management HTTP API. They refuse to run if it equals the application's `RABBITMQ_VHOST`, and delete it at the end. Retry delays are 300 ms and 600 ms. Run only this suite with `npm run build && node --test test/retry-dlq.test.mjs`.

## Project structure

```text
src/
├── main.ts                 # Application bootstrap (global /api prefix, port, logging)
├── app.module.ts           # Root module (global ConfigModule)
├── config/
│   └── configuration.ts    # Typed configuration factory with validation
├── common/                 # Shared helpers: X-User-Id decorator, UUID pipe, header and error helpers
├── database/
│   ├── database.module.ts  # TypeORM connection (TypeOrmModule.forRootAsync)
│   ├── typeorm.config.ts   # Shared TypeORM options (app + CLI), synchronize disabled
│   ├── data-source.ts      # DataSource for the TypeORM CLI (migration scripts)
│   └── migrations/         # Schema migrations (source of truth)
├── infrastructure/
│   ├── rabbitmq/           # RabbitMQ connection (recovery, confirms, consumers, shutdown) and topology
│   └── storage/            # ExportStorage interface + EXPORT_STORAGE token, StorageModule (STORAGE_DRIVER),
│                           # S3ExportStorage (s3: multipart uploads, presigned URLs),
│                           # LocalExportFiles (local: EXPORT_FILES_DIR), shared file-key validation
├── modules/
│   ├── customers/          # CustomersModule: entity, repository, service, filters
│   └── exports/            # ExportsModule: POST /exports, GET /exports/:id(/download), DTOs, idempotency
│       └── messaging/      # Export job message, publisher, dispatch (+ retry task)
└── workers/
    └── export-worker/      # Export Worker process: main.ts (entry point), module, consumer,
                            # processor (claim/stream/complete/fail/retry), CSV transform, file writer,
                            # retry policy, failure classifier, retry/dead-letter publisher,
                            # expiration cleanup task
test/                       # Integration tests (node:test, run against dist/): npm run test:e2e
infra/
├── minio/                  # init.sh (bucket setup run by minio-init), lifecycle.json (MinIO)
└── s3/                     # app-policy.json (least-privilege IAM), lifecycle.json and
                            # bucket-policy.json (AWS); BUCKET_NAME is replaced at setup
```
