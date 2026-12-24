import { plainToInstance } from 'class-transformer';
import { IsUUID, validateSync } from 'class-validator';

/** AMQP `type` property of export job messages. */
export const EXPORT_JOB_MESSAGE_TYPE = 'export.requested';

/**
 * Body of an export job message, published as UTF-8 JSON:
 *
 * ```json
 * { "exportId": "4433f732-68e1-4b49-8011-2a634937b2db" }
 * ```
 *
 * The message carries only the id: the export's filters and state are read
 * from PostgreSQL, the source of truth, when the job is processed.
 */
export class ExportJobMessageDto {
  @IsUUID('all')
  exportId: string;
}

export class InvalidExportJobMessageError extends Error {
  constructor(message: string) {
    super(`Invalid export job message: ${message}`);
    this.name = 'InvalidExportJobMessageError';
  }
}

export function serializeExportJobMessage(exportId: string): Buffer {
  const body: ExportJobMessageDto = { exportId };
  return Buffer.from(JSON.stringify(body), 'utf8');
}

/** Parses and validates a message body; unknown properties are rejected. */
export function parseExportJobMessage(content: Buffer): ExportJobMessageDto {
  let body: unknown;
  try {
    body = JSON.parse(content.toString('utf8'));
  } catch {
    throw new InvalidExportJobMessageError('the body is not valid JSON');
  }
  if (typeof body !== 'object' || body === null || Array.isArray(body)) {
    throw new InvalidExportJobMessageError('the body must be a JSON object');
  }

  const message = plainToInstance(ExportJobMessageDto, body);
  const errors = validateSync(message, {
    whitelist: true,
    forbidNonWhitelisted: true,
    forbidUnknownValues: true,
  });
  if (errors.length > 0) {
    const reasons = errors.flatMap((error) =>
      Object.values(error.constraints ?? {}),
    );
    throw new InvalidExportJobMessageError(reasons.join('; '));
  }
  return message;
}
