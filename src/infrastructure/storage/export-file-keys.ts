import { UUID_PATTERN } from '../../common/http/uuid.js';

/** A lower-case UUID, the only form this application writes in file keys. */
export const LOWER_UUID =
  '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}';

const FILE_KEY_PATTERN = new RegExp(`^(${LOWER_UUID})\\.csv$`);

/**
 * The file key of an export, `<exportId>.csv` (what `exports.file_key`
 * stores, in every storage). The id comes from the database (uuid column),
 * so this never fails; it guarantees that a key can never point anywhere
 * else (no path or key separators).
 */
export function fileKeyForExport(exportId: string): string {
  if (!UUID_PATTERN.test(exportId)) {
    throw new Error('Export id is not a UUID.');
  }
  return `${exportId.toLowerCase()}.csv`;
}

/**
 * Validates a stored file key before it is used to build a path or an
 * object key, and returns it.
 */
export function checkFileKey(fileKey: string): string {
  if (!fileKey.endsWith('.csv')) {
    throw new Error('Invalid export file key.');
  }
  fileKeyForExport(fileKey.slice(0, -'.csv'.length));
  return fileKey;
}

/** The export id of a file key written by this application, or null. */
export function exportIdOfFileKey(fileKey: string): string | null {
  return FILE_KEY_PATTERN.exec(fileKey)?.[1] ?? null;
}
