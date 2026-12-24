import { Transform, type TransformCallback } from 'node:stream';
import type { Options } from 'csv-stringify';
import { stringify } from 'csv-stringify/sync';
import type { CustomerRecord } from '../../modules/customers/customers.repository.js';

/**
 * CSV format of an export: RFC 4180, comma-separated, CRLF line endings,
 * UTF-8 without BOM, one header row (also in an empty export). Produced by
 * csv-stringify; the output is byte-for-byte the same as the Phase 06
 * format.
 */
export const CSV_COLUMNS = [
  'id',
  'first_name',
  'last_name',
  'email',
  'country',
  'created_at',
] as const;

/**
 * Spreadsheet applications treat a cell starting with one of these as a
 * formula (CSV/formula injection). Such values are prefixed with `'`, which
 * makes them plain text.
 */
const FORMULA_PREFIX = /^[=+\-@\t\r]/;

export function neutralizeFormula(value: string): string {
  return FORMULA_PREFIX.test(value) ? `'${value}` : value;
}

/**
 * csv-stringify settings. By default it quotes fields containing the
 * delimiter, a quote or the whole record delimiter (`\r\n`); `quoted_match`
 * also quotes a lone `\r` or `\n`, as RFC 4180 requires. Quotes inside a
 * quoted field are doubled.
 */
const STRINGIFY_OPTIONS: Options = {
  delimiter: ',',
  record_delimiter: '\r\n',
  quoted_match: /[\r\n]/,
  cast: { string: neutralizeFormula },
};

/** One piece of the CSV file, and how many customer rows it contains. */
export interface CsvChunk {
  text: string;
  records: number;
}

function toCsvRow(record: CustomerRecord): string[] {
  return [
    record.id,
    record.firstName,
    record.lastName,
    record.email,
    record.country,
    record.createdAt.toISOString(),
  ];
}

/** CSV text of some rows (without a header). */
export function stringifyRows(rows: string[][]): string {
  return rows.length === 0 ? '' : stringify(rows, STRINGIFY_OPTIONS);
}

/**
 * The CSV transform stream: customer batches in (object mode, from the
 * keyset reader), CSV chunks out (object mode, one per batch, to the file
 * writer). The header row is emitted exactly once, before the first rows,
 * or on its own when there are no rows at all.
 *
 * Both buffers hold at most one item, so backpressure from the file writer
 * reaches the database reader after about one batch.
 */
export class CustomerCsvTransform extends Transform {
  private headerEmitted = false;
  private encoded = 0;

  constructor() {
    super({
      writableObjectMode: true,
      readableObjectMode: true,
      writableHighWaterMark: 1,
      readableHighWaterMark: 1,
    });
  }

  /** Customer rows turned into CSV so far. */
  get recordsEncoded(): number {
    return this.encoded;
  }

  override _transform(
    batch: readonly CustomerRecord[],
    _encoding: BufferEncoding,
    callback: TransformCallback,
  ): void {
    try {
      const text = stringifyRows(batch.map(toCsvRow));
      this.encoded += batch.length;
      this.emitChunk(text, batch.length);
      callback();
    } catch (error) {
      callback(error as Error);
    }
  }

  override _flush(callback: TransformCallback): void {
    if (!this.headerEmitted) {
      this.emitChunk('', 0);
    }
    callback();
  }

  private emitChunk(rowsText: string, records: number): void {
    if (this.headerEmitted && records === 0) {
      return;
    }
    const text = this.headerEmitted
      ? rowsText
      : stringifyRows([[...CSV_COLUMNS]]) + rowsText;
    this.headerEmitted = true;
    this.push({ text, records } satisfies CsvChunk);
  }
}
