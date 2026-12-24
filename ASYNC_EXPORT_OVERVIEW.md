# Async CSV Export — технический обзор

Документ описывает то, что **реально реализовано** в коде (состояние рабочей копии), а не исходный план.

---

## 1. Обзор проекта

Сервис асинхронно выгружает клиентов (`customers`) в CSV. Клиент создаёт запрос на экспорт, получает `id`, опрашивает статус и скачивает готовый файл. Файл доступен 24 часа.

Проект состоит из **двух отдельных процессов NestJS** и трёх инфраструктурных сервисов:

| Компонент | Где | Роль |
|---|---|---|
| **API** | `src/main.ts`, `npm run start:dev` | HTTP-эндпоинты, запись экспорта в БД, публикация задачи в RabbitMQ, выдача ссылки на скачивание. Задачи **не обрабатывает**. |
| **Export Worker** | `src/workers/export-worker/main.ts`, `npm run start:worker` | Потребляет задачи из RabbitMQ, генерирует CSV, загружает в хранилище, обновляет статус. Также запускает очистку просроченных файлов. HTTP-сервера нет. |
| **PostgreSQL 18** | Docker | Таблицы `customers` и `exports`. Источник истины о состоянии экспорта. |
| **RabbitMQ 4** | Docker | Очередь задач, ретраи с задержкой, dead-letter очередь. |
| **MinIO** | Docker | S3-совместимое хранилище CSV-файлов. Приложение работает с ним через AWS SDK, как с обычным S3. |

API и Worker запускаются на хосте, Docker Compose поднимает только инфраструктуру.

Хранилище выбирается через `STORAGE_DRIVER`: `s3` (MinIO/AWS) или `local` (папка `EXPORT_FILES_DIR`). **В коде по умолчанию стоит `local`**, а в `.env.example` и `.env` — `s3`. Дальше описан режим `s3`.

---

## 2. API-эндпоинты

У всех маршрутов есть глобальный префикс **`/api`** (`src/main.ts`), поэтому реальные пути — `/api/exports...`. Контроллер: `src/modules/exports/exports.controller.ts`.

**Общий заголовок `X-User-Id`** (обязательный, UUID). Аутентификации нет: значение **никак не проверяется** (`src/common/decorators/current-user-id.decorator.ts`). Если заголовка нет, ответ `401`. Если это не UUID или заголовок передан дважды, ответ `400`.

### 2.1. `POST /api/exports` — создать экспорт

**Тело:** `{ "filters": { ... } }`. Поле `filters` обязательно, `{}` выгружает всех клиентов. Неизвестные поля отклоняются.

| Фильтр | Формат | Как работает |
|---|---|---|
| `country` | строка ≤100 | точное совпадение с учётом регистра |
| `firstName`, `lastName` | строка ≤100 | `ILIKE '%value%'`, без учёта регистра; `%`, `_`, `\` экранируются |
| `createdAtFrom`, `createdAtTo` | `YYYY-MM-DD` | дни в UTC, обе границы включительно |

**Заголовок `Idempotency-Key`** (необязательный): печатный ASCII длиной до 255 символов, действует в рамках одного пользователя.

```bash
curl -i -X POST http://localhost:3000/api/exports \
  -H 'Content-Type: application/json' \
  -H 'X-User-Id: 6f1c2b9e-1111-4222-8333-444455556666' \
  -H 'Idempotency-Key: abc-123' \
  -d '{"filters":{"country":"Uzbekistan","createdAtFrom":"2026-01-01","createdAtTo":"2026-11-05"}}'
```

```json
HTTP/1.1 202 Accepted
{ "id": "4433f732-68e1-4b49-8011-2a634937b2db", "status": "Pending" }
```

**Что происходит внутри:** валидация → нормализация фильтров → `INSERT ... ON CONFLICT` в `exports` → публикация задачи в RabbitMQ с ожиданием подтверждения (publisher confirm) → `dispatched_at = now()` → ответ `202`. Подробности в разделе 3.

**Коды ответа:**
- `202` — экспорт создан, или повторный запрос с тем же ключом и теми же фильтрами (возвращается существующий экспорт).
- `400` — невалидное тело, фильтры или заголовки (например, `createdAtFrom > createdAtTo`, `2026-02-30`, пустой `country`).
- `401` — нет `X-User-Id`.
- `409` — тот же `Idempotency-Key` уже использован с другими фильтрами.
- `503` — RabbitMQ не подтвердил публикацию. Экспорт **уже сохранён** со статусом `Pending`; его отправит повторный запрос с тем же ключом или фоновая задача (раздел 4).

### 2.2. `GET /api/exports/:id` — статус

```bash
curl -H 'X-User-Id: 6f1c2b9e-1111-4222-8333-444455556666' \
  http://localhost:3000/api/exports/4433f732-68e1-4b49-8011-2a634937b2db
```

```json
{
  "id": "4433f732-68e1-4b49-8011-2a634937b2db",
  "status": "Completed",
  "totalRecords": 125000,
  "processedRecords": 125000,
  "errorMessage": null,
  "createdAt": "2026-12-25T10:00:00.000Z",
  "completedAt": "2026-12-25T10:00:42.000Z",
  "expiresAt": "2026-12-26T10:00:42.000Z"
}
```

**Внутри:** один `SELECT` по `id` и `user_id` (`ExportsRepository.findForUser`). `processedRecords` обновляется воркером во время генерации не чаще раза в секунду, поэтому по нему можно следить за прогрессом.

**Коды ответа:** `200`; `400` — `id` не UUID; `404` — экспорта нет или он принадлежит другому пользователю (эти случаи не различаются).

### 2.3. `GET /api/exports/:id/download` — скачать CSV

```bash
# -L — пройти по редиректу в MinIO, -OJ — сохранить под именем из ответа
curl -fLOJ -H 'X-User-Id: 6f1c2b9e-1111-4222-8333-444455556666' \
  http://localhost:3000/api/exports/4433f732-68e1-4b49-8011-2a634937b2db/download
```

**Внутри** (`ExportsService.openDownload`):
1. Проверяются владелец и статус.
2. Проверяется `expires_at > now()` по часам PostgreSQL.
3. `HeadObject` в MinIO проверяет, что файл существует.
4. Генерируется **presigned GET URL** и возвращается редирект.

Сам файл через NestJS **не проходит**.

**Ответы:**
- `302 Found`, `Location: <presigned URL>`. Имя файла — `export-<id>.csv`.
- `404` — нет экспорта или чужой экспорт.
- `409` — статус `Pending`, `Processing` или `Failed`.
- `410` — статус `Expired`; или `Completed`, но `expires_at` уже прошёл; или файл пропал из хранилища.

Для `STORAGE_DRIVER=local` вместо редиректа возвращается `200` со стримом файла (`stream.pipeline` в контроллере).

> Других эндпоинтов, например списка экспортов пользователя, нет.

---

## 3. Полный цикл экспорта

1. **Валидация** (API). `ValidationPipe` проверяет `CreateExportDto` (`dto/create-export.dto.ts`), декораторы проверяют заголовки `X-User-Id` и `Idempotency-Key`.
2. **Обработка фильтров.** `normalizeExportFilters` (`export-filters.ts`) обрезает пробелы у строк, отбрасывает `null` и прогоняет фильтры через `toCustomerCriteria`: там проверяются реальность дат, порядок диапазона и пустые строки. Затем вычисляется `filters_hash` — SHA-256 от канонического JSON с отсортированными ключами.
3. **Запись в PostgreSQL.** `ExportsRepository.insertOrFindByIdempotencyKey` выполняет один `INSERT ... ON CONFLICT (user_id, idempotency_key) DO NOTHING RETURNING`. При конфликте читается существующая строка: если хэш тот же, возвращается она, если другой — `409`. Новый экспорт создаётся со статусом `Pending`.
4. **Публикация в RabbitMQ.** `ExportDispatchService.dispatch` → `ExportsRepository.dispatchOnce`. В транзакции строка блокируется `SELECT ... FOR UPDATE` (только если она `Pending` и `dispatched_at IS NULL`). Затем `ExportJobPublisher.publish` отправляет `{"exportId": "..."}` в exchange `exports` с ключом `export.requested` и ждёт подтверждения брокера. После этого выставляется `dispatched_at = now()` и транзакция коммитится. Клиент получает `202`.
5. **Доставка воркеру.** Сообщение лежит в очереди `exports.jobs`. `ExportJobConsumer` получает его с ручным ack и `prefetch = RABBITMQ_PREFETCH` (по умолчанию 1).
6. **Захват задачи.** `ExportProcessor.run` → `claimForProcessing`: `UPDATE ... SET status='Processing', attempts=attempts+1, processed_records=0 WHERE id=$1 AND status='Pending' RETURNING filters`. Если ни одна строка не обновилась, задача пропускается (это защита от дублей).
7. **Чтение клиентов.** `CustomersService.readBatchesByFilters` — async-генератор с keyset-пагинацией по `(created_at, id)`, по `EXPORT_BATCH_SIZE` строк (по умолчанию 1000) за запрос.
8. **Генерация CSV.** `stream.pipeline` соединяет: `Readable.from(batches)` → `CustomerCsvTransform` (csv-stringify, заголовок пишется один раз) → `CsvFileWriter`.
   - Колонки: `id, first_name, last_name, email, country, created_at`.
   - Формат: RFC 4180, разделитель строк CRLF, UTF-8 без BOM.
   - Значения, начинающиеся с `= + - @ \t \r`, получают префикс `'` (защита от formula injection).
9. **Загрузка в MinIO.** `CsvFileWriter` пишет каждый чанк в `S3ExportFileUpload` (multipart upload через `@aws-sdk/lib-storage`). Примерно раз в секунду обновляется `processed_records`. Если записано меньше строк, чем закодировано, выбрасывается ошибка. Затем вызывается `upload.complete()`, и только после этого объект `exports/<id>.csv` становится видимым.
10. **Обновление статуса.** `markCompleted`: `status='Completed'`, `file_key='<id>.csv'`, `total_records`, `completed_at=now()`, `expires_at=now()+24h`. Условие `WHERE status='Processing' AND attempts=<номер попытки>` гарантирует, что чужое состояние не перезапишется. После коммита сообщение получает ack.
11. **Скачивание.** Клиент вызывает `/download` и получает `302` на presigned URL. Браузер или curl скачивает файл напрямую из MinIO (раздел 2.3).
12. **Истечение срока.** Через 24 часа `ExportCleanupTask` в воркере удаляет объект и переводит экспорт в `Expired` (раздел 5).

---

## 4. RabbitMQ — фоновая обработка

**Зачем:** API отвечает сразу, а тяжёлая генерация идёт в отдельном процессе. Очередь также даёт подтверждение доставки, ретраи с задержкой и DLQ.

### Топология

Топология объявляется на каждом (пере)подключении в `src/infrastructure/rabbitmq/rabbitmq.topology.ts`.

| Exchange (direct, durable) | Routing key | Очередь | Назначение |
|---|---|---|---|
| `exports` | `export.requested` | `exports.jobs` (classic, durable) | основные задачи |
| `exports.retry` | `retry.<delay>ms` | `exports.retry.<delay>ms` (quorum, `x-message-ttl=<delay>`) | отложенный ретрай. Консьюмеров нет: по истечении TTL сообщение dead-letter'ится обратно в `exports` / `export.requested` |
| `exports.dlx` | `export.dead` | `exports.dead` (classic, без TTL) | «мёртвые» задачи. Лежат до ручного разбора |

Ретрай-очереди объявляет только воркер (`ExportJobRetryPublisher.onModuleInit`). При настройках по умолчанию (`EXPORT_MAX_ATTEMPTS=6`, base 5000, max 80000) это `exports.retry.5000ms`, `exports.retry.10000ms`, `exports.retry.20000ms`, `exports.retry.40000ms` и `exports.retry.80000ms`.

### Соединение

Используется одно соединение на процесс, класс `RabbitMqConnection` (`rabbitmq.connection.ts`, amqplib):
- Переподключается с экспоненциальной задержкой от 1 до 30 с. Если брокер недоступен, процесс всё равно стартует (ждёт до 5 с).
- Публикация идёт через confirm channel с флагами `persistent: true` и `mandatory: true`. Подтверждение ждём до `RABBITMQ_PUBLISH_TIMEOUT_MS` (5 с). Если сообщение вернулось как unroutable, это ошибка, и соединение пересоздаётся.

### Сообщение

- Тело: `{"exportId":"<uuid>"}` — **только id**. Фильтры и состояние воркер читает из PostgreSQL.
- Свойства: `contentType=application/json`, `type=export.requested`, `appId=async-csv-export`, `messageId` (случайный UUID), `timestamp`.
- Воркер валидирует тело (`parseExportJobMessage`); лишние поля запрещены.

### Producer

`ExportJobPublisher.publish` вызывается из `ExportDispatchService`. Если публикация не удалась:
- клиент получает `503`, а `dispatched_at` остаётся `NULL`;
- **`ExportDispatchRetryTask`** (работает в API, каждые `EXPORT_DISPATCH_RETRY_INTERVAL_MS` = 30 с) находит `Pending`-экспорты без `dispatched_at` старше 5 с и публикует их, до 100 за проход, с `FOR UPDATE SKIP LOCKED`.

Transactional outbox **не реализован**: запись в БД и публикация — это два отдельных действия, а фоновая задача закрывает разрыв между ними.

### Consumer и ack

`ExportJobConsumer.handle` → `ExportProcessor.run` → `settle`. Ack делается **вручную и только после того**, как результат зафиксирован в PostgreSQL, а нужное сообщение (ретрай или DLQ) подтверждено брокером.

| Результат обработки | Действие |
|---|---|
| `completed`, `skipped` (уже Processing/Completed/Expired), `superseded` | ack |
| временная ошибка, попытки остались → экспорт снова `Pending` | публикация в `exports.retry.<delay>ms`, затем ack |
| постоянная или неизвестная ошибка, или попытки исчерпаны → `Failed` | публикация в `exports.dead`, затем ack |
| экспорт не найден, или тело сообщения невалидно | в DLQ, затем ack |
| экспорт уже `Failed` (повторная доставка) | DLQ публикуется повторно (тот же `x-dlq-key`), затем ack |
| не удалось сделать claim (PostgreSQL недоступен) | ретрай с заголовком `x-claim-retries`; когда лимит исчерпан — DLQ `claim-unavailable`, экспорт остаётся `Pending` |
| результат не удалось записать в БД | копия в ретрай-очередь (или DLQ, если `MAX_ATTEMPTS=1`); экспорт остаётся `Processing` |
| публикация ретрая или DLQ не подтверждена | `nack(requeue=true)` — сообщение будет обработано заново |
| неожиданное исключение в handler | `nack` без requeue — сообщение **теряется** (у `exports.jobs` нет DLX), остаётся только лог |

### Ретраи

- Задержка: `min(EXPORT_RETRY_BASE_DELAY_MS * 2^(n-1), EXPORT_RETRY_MAX_DELAY_MS)`, без jitter (`export-retry.policy.ts`).
- Попытки считает PostgreSQL в колонке `exports.attempts` (растёт при каждом успешном claim). Повтор разрешён, пока `attempt < EXPORT_MAX_ATTEMPTS`.
- Классификация ошибок — `export-failure.classifier.ts`:
  - `transient`: сетевые коды Node, временные ошибки ФС, SQLSTATE `08xxx` и некоторые другие, timeout и 5xx от S3, остановка воркера;
  - `permanent`: невалидные фильтры, S3 `AccessDenied` и подобные;
  - всё остальное — `unclassified`, такие ошибки **не ретраятся**.
- Заголовки ретрая: `x-export-id`, `x-export-attempt`, `x-claim-retries`, `x-retry-reason`, `x-retry-delay-ms`, `x-original-message-id`.
- Заголовки DLQ: `x-failure-category`, `x-failure-reason`, `x-attempts`, `x-dlq-key` (детерминированный, равен `messageId`), `x-failed-at` и др. Персональных данных и текстов ошибок в заголовках нет.
- Автоматического replay из DLQ нет. Повтор делается вручную, например через shovel в UI обратно в `exports` / `export.requested`.

### Дубликаты

Exactly-once не заявлено. Дубликаты безвредны, потому что всё решает состояние в PostgreSQL:
- `claimForProcessing` — атомарный `UPDATE ... WHERE status='Pending'`: из параллельных доставок экспорт захватит только одна;
- все последующие `UPDATE` проверяют `attempts`, поэтому устаревший запуск не перезапишет результат;
- `dispatchOnce` с блокировкой строки не даёт API опубликовать задачу дважды.

### Graceful shutdown

По SIGINT/SIGTERM воркер перестаёт брать новые задачи и ждёт текущие до `RABBITMQ_SHUTDOWN_TIMEOUT_MS` (10 с). Затем прерывает их через `AbortSignal`: генерация останавливается, multipart-загрузка отменяется, экспорт уходит в ретрай как transient `interrupted`. После прерывания ждёт ещё до 10 с.

---

## 5. MinIO — файловое хранилище

**Зачем:** файлы не хранятся ни в API, ни в БД, а скачиваются напрямую из хранилища по временной ссылке. Код работает и с AWS S3 без изменений.

**Где работает:** контейнер `minio` (`docker-compose.yml`, образ `pgsty/minio`):
- S3 API: `127.0.0.1:${MINIO_PORT}` (9000);
- веб-консоль: `127.0.0.1:${MINIO_CONSOLE_PORT}` (9001);
- данные в volume `minio-data`.

**Bucket:** `S3_BUCKET` (в `.env` — `csv-exports`). Его создаёт сервис `minio-init` скриптом `infra/minio/init.sh` при каждом `docker compose up`. Скрипт идемпотентен и делает следующее:
1. создаёт bucket (без версионирования);
2. закрывает анонимный доступ;
3. включает шифрование **SSE-S3** (ключ `MINIO_KMS_SECRET_KEY`);
4. добавляет lifecycle-правило `infra/minio/lifecycle.json`: объекты под `exports/` удаляются через **2 дня** — это страховка на случай, если очистка приложения не сработала;
5. создаёт пользователя приложения `S3_ACCESS_KEY_ID` с минимальной политикой `infra/s3/app-policy.json`: Put/Get/Delete только для `exports/*` плюс List на bucket.

Root-доступ приложение не использует. `infra/s3/bucket-policy.json` и `infra/s3/lifecycle.json` нужны только для AWS, в MinIO они не применяются.

**Подключение:** `S3ExportStorage` (`src/infrastructure/storage/s3-export-storage.ts`) использует `S3Client` с параметрами `S3_ENDPOINT`, `S3_REGION`, `S3_FORCE_PATH_STYLE=true` и ключами пользователя приложения. Таймауты: 5 с на подключение, 30 с на бездействие сокета. Реализацию выбирает `StorageModule` по `STORAGE_DRIVER`.

**Ключи файлов:**
- `exports.file_key` = `<exportId>.csv` (`export-file-keys.ts`, с проверкой формата);
- ключ объекта в bucket = `exports/<exportId>.csv`;
- `file_key` записывается в БД только в `markCompleted`.

**Загрузка:** `Upload` из `@aws-sdk/lib-storage` читает из `PassThrough`. Размер части — `S3_UPLOAD_PART_SIZE_MB` (16 МиБ), одновременно грузится до `S3_UPLOAD_QUEUE_SIZE` (4) частей. Если файл меньше одной части, делается один `PutObject`. При ошибке или отмене выполняется `AbortMultipartUpload`, и неполный объект никогда не становится видимым.

**Скачивание:** через **presigned URL**, а не через NestJS. Время жизни ссылки — `min(S3_PRESIGNED_URL_TTL_SECONDS (300), время до expires_at)`. Ссылка подписывается для `S3_PUBLIC_ENDPOINT`, а если он не задан — для `S3_ENDPOINT` (`http://127.0.0.1:9000`). Поэтому ссылка работает только с той же машины, пока не задан публичный endpoint.

**24 часа и удаление:**
- `expires_at = completed_at + 24h` выставляется в момент `Completed`.
- `/download` перестаёт отдавать файл (`410`) сразу после `expires_at`, даже если очистка ещё не запускалась.
- `ExportCleanupTask` (`src/workers/export-worker/export-cleanup.task.ts`, **только в воркере**) запускается при старте и затем каждые `EXPORT_CLEANUP_INTERVAL_MS` (60 с). Он находит `Completed` с `expires_at <= now()` и для каждого в отдельной транзакции:
  1. блокирует строку (`FOR UPDATE SKIP LOCKED`);
  2. **физически удаляет** объект (`HeadObject` + `DeleteObject`);
  3. ставит статус `Expired`.

  Если удалить объект не получилось, экспорт остаётся `Completed` до следующего прохода.
- Раз в 15 минут выполняется sweep «сирот»: файлы `Failed`/`Expired`-экспортов старше `EXPORT_ORPHAN_FILE_MIN_AGE_MS` (1 ч) удаляются.
- Страховка на уровне MinIO — lifecycle-правило на 2 дня.

### Подходит ли это для миллионов строк

**Да, реализация потоковая, и весь CSV в память не загружается:**
- в памяти одна-две пачки клиентов (по 1000 строк) и CSV-текст одной пачки;
- буфер загрузки — примерно `partSize × queueSize` = 16 × 4 = **~64 МиБ на один экспорт**, независимо от размера файла;
- multipart upload **реализован**. Лимит S3 — 10 000 частей, при частях по 16 МиБ это ~156 ГиБ на файл, что с большим запасом покрывает миллионы строк (порядка 150 байт на строку);
- backpressure работает: `upload.write()` ждёт `drain` у `PassThrough`, а у `CsvFileWriter` и transform `highWaterMark = 1`, поэтому чтение из БД приостанавливается, пока MinIO не примет данные.

**Ограничения:**
- Один воркер с `prefetch=1` обрабатывает один экспорт за раз. Параллельность — это `RABBITMQ_PREFETCH` × число процессов воркера, и каждый экспорт добавляет около 64 МиБ.
- При `prefetch > 1` память растёт линейно.
- Если выгрузка длинная, а воркер упал, экспорт навсегда остаётся в `Processing` (раздел 9).
- Файл хранится в одном объекте, сжатия нет.

### Как посмотреть файлы в MinIO

1. **Веб-консоль:** http://127.0.0.1:9001. Логин — `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` из `.env`. Дальше: Object Browser → `csv-exports` → `exports/`.
2. **CLI через `mc` внутри `minio-init`** (там уже настроен alias `local` с root-доступом):

   ```bash
   docker compose exec minio-init sh -c 'mc ls "local/$S3_BUCKET/exports/"'
   docker compose exec minio-init sh -c 'mc stat "local/$S3_BUCKET/exports/<exportId>.csv"'
   docker compose exec minio-init sh -c 'mc cat "local/$S3_BUCKET/exports/<exportId>.csv"' | head
   docker compose exec minio-init sh -c 'mc ilm rule ls "local/$S3_BUCKET"'   # lifecycle-правила
   ```

Читать файлы напрямую из volume `minio-data` бесполезно: объекты зашифрованы SSE-S3.

---

## 6. PostgreSQL — база данных

Схема создаётся **только миграциями** (`src/database/migrations/`), `synchronize: false`.

### Таблица `exports`

| Колонка | Назначение |
|---|---|
| `id` (uuid) | id экспорта, он же часть имени файла |
| `user_id` (uuid) | владелец (из `X-User-Id`) |
| `filters` (jsonb), `filters_hash` | нормализованные фильтры и их SHA-256 (для идемпотентности) |
| `idempotency_key` | ключ из заголовка, может быть `NULL` |
| `status` (enum `export_status_enum`) | состояние экспорта |
| `dispatched_at` | когда брокер подтвердил публикацию задачи; `NULL` — ещё не опубликована |
| `attempts` | число успешных claim'ов; используется как «fencing token» во всех `UPDATE` воркера |
| `processed_records` / `total_records` | прогресс и итоговое число строк в файле |
| `file_key` | `<id>.csv` (ключ в хранилище, не путь) |
| `error_message` | безопасный для пользователя текст ошибки (`Failed`) |
| `started_at`, `completed_at`, `expires_at`, `created_at`, `updated_at` | время начала обработки, завершения, истечения срока, создания и изменения записи |

### Жизненный цикл статуса

```
Pending ──claim──► Processing ──успех──► Completed ──24ч + cleanup──► Expired
   ▲                   │
   └──transient retry──┤
                       └──permanent / попытки исчерпаны──► Failed
```

Каждый переход — условный `UPDATE ... WHERE status = <ожидаемый> [AND attempts = N]`, поэтому некорректный переход просто ничего не меняет. CHECK-ограничение не позволяет `Completed` без `expires_at`.

### Запрос клиентов

`CustomersRepository.findPageByCriteria`:

```sql
SELECT id, first_name, last_name, email, country, created_at, <created_at с микросекундами>
FROM customers
WHERE [country = $] [AND first_name ILIKE $] [AND last_name ILIKE $]
      [AND created_at >= $from] [AND created_at < $to + 1 день]
      [AND (created_at, id) > ($cursorCreatedAt, $cursorId)]
ORDER BY created_at, id
LIMIT $batchSize
```

Курсор хранит `created_at` как текст с микросекундами, чтобы при переходе между страницами не терять и не дублировать строки.

### Индексы

| Индекс | Для чего |
|---|---|
| `customers (country, created_at, id)` | фильтр по стране + диапазон + keyset-порядок |
| `customers (created_at, id)` | то же без страны |
| `UNIQUE exports (user_id, idempotency_key)` | идемпотентность (`NULL`-ключи не конфликтуют между собой) |
| `exports (expires_at, id) WHERE status='Completed'` | поиск просроченных при очистке |
| `exports (status, created_at)`, `exports (user_id, created_at)` | сканы по статусу и по пользователю |

Для `firstName`/`lastName` индексов **нет**: строки отсеиваются уже после чтения по индексу.

### Идемпотентность

Реализована через уникальный индекс и `INSERT ... ON CONFLICT DO NOTHING`:
- тот же ключ и тот же `filters_hash` — возвращается существующий экспорт (если он ещё не был опубликован, задача публикуется);
- тот же ключ, другой хэш — `409`;
- запросы без ключа всегда создают новый экспорт.

---

## 7. Обработка больших объёмов

Что реально реализовано:

- **БД:** keyset-пагинация, а не OFFSET и не серверный курсор. Каждая пачка — отдельный короткий запрос **вне транзакции**, в памяти держится только текущая пачка.
- **Поток данных:**
  ```
  PostgreSQL ─(пачка 1000 строк)─► Readable.from(generator, hwm=1)
     ─► CustomerCsvTransform (csv-stringify/sync на пачку, hwm=1)
     ─► CsvFileWriter (hwm=1, ждёт upload.write)
     ─► PassThrough ─► lib-storage Upload ─(части по 16 МиБ, 4 параллельно)─► MinIO
  ```
- **Backpressure:** проходит по всей цепочке. Пока MinIO не принял байты, следующая пачка из БД не читается. Ошибка или отмена через `AbortSignal` разрушает весь pipeline, останавливает генератор (`batches.return()`) и отменяет загрузку.
- **Прогресс:** обновляется в БД не чаще раза в секунду, а не на каждую пачку.
- **Узкие места:**
  - Для `firstName`/`lastName` индекса нет: при редких совпадениях каждый запрос страницы сканирует много строк по индексу `created_at`.
  - Нет единого снимка данных: клиенты, добавленные или изменённые во время выгрузки, могут попасть в файл или не попасть (READ COMMITTED на каждую пачку).
  - `csv-stringify/sync` синхронно кодирует пачку. При 1000 строк это незначительно, но при `EXPORT_BATCH_SIZE` до 10 000 event loop блокируется дольше.
  - Основная цена по памяти — буфер multipart (~64 МиБ на экспорт).

---

## 8. Как запустить и проверить

Все значения берутся из `.env` (шаблон — `.env.example`). Команды для Git Bash.

```bash
# 1. Инфраструктура (postgres, rabbitmq, minio, minio-init) и ожидание healthy
docker compose up -d --wait
docker compose ps

# 2. Зависимости и миграции
npm install
npm run migration:run

# 3. API (порт PORT=3000, префикс /api) и воркер — в разных терминалах
npm run start:dev
npm run start:worker
```

`nest start` пересобирает `dist/` при каждом запуске, поэтому в watch-режиме держите только один из процессов (или используйте `npm run build` и `:prod`-скрипты).

**Тестовые данные.** Скрипт `seed:customers` и файл `src/database/seeds/seed-customers.ts` **удалены** в текущей рабочей копии, поэтому таблица `customers` изначально пуста. Для ручной проверки её можно заполнить SQL-запросом. Это не часть проекта:

```bash
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
INSERT INTO customers (first_name, last_name, email, country, created_at)
SELECT 'Name' || g, 'Last' || g, 'user' || g || '@example.com',
       (ARRAY['Uzbekistan','Germany','USA'])[1 + g % 3],
       now() - (g % 365) * interval '1 day'
FROM generate_series(1, 1000000) g;
SQL
```

**PostgreSQL:**

```bash
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
# внутри:
SELECT id, status, attempts, processed_records, total_records, dispatched_at, expires_at, error_message
FROM exports ORDER BY created_at DESC LIMIT 10;
```

**RabbitMQ:**
- Management UI: http://127.0.0.1:15672 (`RABBITMQ_USER` / `RABBITMQ_PASSWORD`). Смотреть: Queues → `exports.jobs`, `exports.retry.*`, `exports.dead`, а также Connections → `async-csv-export`.
- Количество сообщений:
  ```bash
  docker compose exec rabbitmq rabbitmqctl list_queues name messages messages_unacknowledged consumers
  ```
- Посмотреть DLQ, не удаляя сообщения:
  ```bash
  curl -u "$RABBITMQ_USER:$RABBITMQ_PASSWORD" -H 'content-type: application/json' \
    -X POST http://127.0.0.1:15672/api/queues/%2F/exports.dead/get \
    -d '{"count":10,"ackmode":"ack_requeue_true","encoding":"auto"}'
  ```

**MinIO:** см. раздел 5 (консоль на 9001, `mc` через `minio-init`).

**Логи:**
- `docker compose logs -f rabbitmq|minio|minio-init|postgres`;
- в консоли воркера видны переходы статусов: `Pending -> Processing`, `Processing -> Completed`, `retry scheduled`, `Dead letter ... published`, сводки cleanup.

---

## 9. Важные замечания

### Подтверждённые проблемы

1. **Нет восстановления «зависших» экспортов.** Если воркер упал после claim или не смог записать результат, экспорт навсегда остаётся `Processing`: повторные доставки его пропускают (`skipped`), и никакая задача его не возвращает. Об этом прямо сказано в коде (`export-processor.service.ts`, `export-cleanup.task.ts`) и в README.
2. **Нет аутентификации.** `X-User-Id` берётся из заголовка без проверки, поэтому любой, кто знает UUID пользователя и id экспорта, может скачать его файл.
3. **Исключение в handler'е консьюмера** приводит к `nack` без requeue, а у `exports.jobs` нет DLX, поэтому сообщение пропадает. Сейчас handler сам ловит известные ошибки, так что это крайний случай, но защиты от него нет.
4. **`claim-unavailable`:** если PostgreSQL недоступен дольше суммы задержек ретраев (по умолчанию 5 + 10 с), задачи уходят в DLQ, а экспорты остаются `Pending` с выставленным `dispatched_at`. Фоновая задача API их **не** переотправит, нужен ручной replay из DLQ.
5. **Тесты и сид удалены** (`test/*.test.mjs`, `seed-customers.ts`), но скрипт `test:e2e` в `package.json` и его описание в README остались.

### Потенциальные улучшения / риски

- **Transactional outbox нет.** Публикация выполняется внутри транзакции с `FOR UPDATE` и ждёт confirm до 5 с: при медленном RabbitMQ соединения пула БД удерживаются дольше. Если confirm не пришёл по таймауту, сообщение могло всё-таки дойти, а клиент получит `503`. Возникающий дубль безвреден благодаря claim.
- **Presigned URL подписывается на `S3_ENDPOINT`** (`127.0.0.1:9000`). Для доступа извне нужен `S3_PUBLIC_ENDPOINT`.
- **Масштабирование:** один экспорт на процесс воркера (`prefetch=1`), ~64 МиБ буфера на каждый параллельный экспорт. Для имён нет индекса (`ILIKE '%…%'`).
- **Нет консистентного снимка данных** на время выгрузки (раздел 7).
- **Дефолт `STORAGE_DRIVER` в коде — `local`.** Если переменная не задана, MinIO не используется вообще, а файлы пишутся в `storage/exports`. API и воркер обязаны иметь одинаковые настройки хранилища.
- **Ретраи без jitter.** При массовом сбое все повторы придут одновременно.
