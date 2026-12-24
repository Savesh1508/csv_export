import { Injectable } from '@nestjs/common';
import {
  type CustomerCriteria,
  type CustomerFilters,
  InvalidCustomerFiltersError,
  toCustomerCriteria,
} from './customer-filters.js';
import {
  type CustomerCursor,
  type CustomerRecord,
  CustomersRepository,
} from './customers.repository.js';

/** Upper bound for one read, so a caller can never load a whole table. */
export const MAX_CUSTOMERS_PER_QUERY = 10_000;

function checkLimit(name: string, limit: number): void {
  if (
    !Number.isInteger(limit) ||
    limit < 1 ||
    limit > MAX_CUSTOMERS_PER_QUERY
  ) {
    throw new InvalidCustomerFiltersError(
      `${name} must be an integer between 1 and ${MAX_CUSTOMERS_PER_QUERY}.`,
    );
  }
}

/**
 * Reads customers matching export filters. Throws
 * {@link InvalidCustomerFiltersError} for malformed filters or batch sizes.
 */
@Injectable()
export class CustomersService {
  constructor(private readonly customersRepository: CustomersRepository) {}

  /**
   * Every customer matching the filters, ordered by (createdAt, id), as
   * batches of at most `batchSize` records, read with keyset pagination: one
   * short query per batch (no OFFSET, no transaction held open between
   * batches), each continuing strictly after the last row of the previous
   * batch.
   *
   * The filters and batch size are validated immediately (throws
   * {@link InvalidCustomerFiltersError}); the queries run as the returned
   * iterator is consumed, one batch at a time. Only the current batch is in
   * memory, and no further batch is read once the consumer stops (for
   * example when a stream pipeline is destroyed).
   *
   * Each batch is a separate statement under READ COMMITTED: customers
   * inserted or changed while the iteration runs may or may not be included,
   * depending on whether the cursor has passed them.
   */
  readBatchesByFilters(
    filters: CustomerFilters,
    batchSize: number,
  ): AsyncGenerator<CustomerRecord[], void, undefined> {
    checkLimit('batchSize', batchSize);
    return this.readBatches(toCustomerCriteria(filters), batchSize);
  }

  private async *readBatches(
    criteria: CustomerCriteria,
    batchSize: number,
  ): AsyncGenerator<CustomerRecord[], void, undefined> {
    let after: CustomerCursor | null = null;
    for (;;) {
      const page = await this.customersRepository.findPageByCriteria(
        criteria,
        after,
        batchSize,
      );
      if (page.records.length > 0) {
        yield page.records;
      }
      // A short page means nothing more matched when it was read.
      if (page.records.length < batchSize || page.last === null) {
        return;
      }
      after = page.last;
    }
  }
}
