import { Injectable } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import type { Repository, SelectQueryBuilder } from 'typeorm';
import type { CustomerCriteria } from './customer-filters.js';
import { Customer } from './entities/customer.entity.js';

/** Columns an export needs. `updated_at` is not exported, so not selected. */
export type CustomerRecord = Pick<
  Customer,
  'id' | 'firstName' | 'lastName' | 'email' | 'country' | 'createdAt'
>;

const ALIAS = 'customer';

/**
 * `ILIKE` pattern matching `value` anywhere in the column. `\`, `%` and `_`
 * in the value are escaped, so they match themselves, not any characters.
 */
function containsPattern(value: string): string {
  return `%${value.replace(/[\\%_]/g, '\\$&')}%`;
}

/**
 * Keyset pagination position: the `(created_at, id)` of the last customer of
 * a page. `createdAt` is the exact stored value as ISO 8601 text with
 * microseconds: a JavaScript Date keeps only milliseconds, so using it as the
 * cursor would skip or repeat rows whose timestamps differ by less than 1 ms.
 */
export interface CustomerCursor {
  createdAt: string;
  id: string;
}

/** One keyset page: the customers, and the cursor of its last row. */
export interface CustomerPage {
  records: CustomerRecord[];
  /** Null when the page is empty. */
  last: CustomerCursor | null;
}

interface RawCustomerPageRow {
  id: string;
  first_name: string;
  last_name: string;
  email: string;
  country: string;
  created_at: Date;
  cursor_created_at: string;
}

/**
 * `created_at` as exact, time-zone independent text (UTC, microseconds), for
 * the cursor. The colons are quoted literals so they cannot be mistaken for
 * TypeORM `:parameters`.
 */
const CURSOR_CREATED_AT_SQL = `to_char("${ALIAS}"."created_at" AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24":"MI":"SS.US"Z"')`;

/**
 * Data access for customers (export reads only). All values are bound as
 * query parameters. Results are ordered by (created_at, id), which matches
 * the IDX_customers_country_created_at_id and IDX_customers_created_at_id
 * indexes. The firstName / lastName substring filters use no index: they
 * are checked on the rows those indexes yield.
 */
@Injectable()
export class CustomersRepository {
  constructor(
    @InjectRepository(Customer)
    private readonly repository: Repository<Customer>,
  ) {}

  /**
   * Keyset pagination: at most `limit` matching customers that come strictly
   * after `after` in (created_at, id) order, or the first page if `after` is
   * null. One short statement, outside any transaction.
   *
   * The row comparison `(created_at, id) > (cursor)` is lexicographic, so
   * customers sharing the cursor's created_at but with a greater id are not
   * skipped, and no customer is returned twice. PostgreSQL uses it as an
   * index condition on IDX_customers_created_at_id or, with a country
   * filter, IDX_customers_country_created_at_id, and reads the index in
   * order: no OFFSET, no sort, cost proportional to the page size.
   */
  async findPageByCriteria(
    criteria: CustomerCriteria,
    after: CustomerCursor | null,
    limit: number,
  ): Promise<CustomerPage> {
    const query = this.buildFilteredQuery(criteria)
      .select(`"${ALIAS}"."id"`, 'id')
      .addSelect(`"${ALIAS}"."first_name"`, 'first_name')
      .addSelect(`"${ALIAS}"."last_name"`, 'last_name')
      .addSelect(`"${ALIAS}"."email"`, 'email')
      .addSelect(`"${ALIAS}"."country"`, 'country')
      .addSelect(`"${ALIAS}"."created_at"`, 'created_at')
      .addSelect(CURSOR_CREATED_AT_SQL, 'cursor_created_at');
    if (after !== null) {
      query.andWhere(
        `("${ALIAS}"."created_at", "${ALIAS}"."id") > ` +
          `(CAST(:afterCreatedAt AS timestamptz), CAST(:afterId AS uuid))`,
        { afterCreatedAt: after.createdAt, afterId: after.id },
      );
    }
    const rows = await query
      .orderBy(`"${ALIAS}"."created_at"`, 'ASC')
      .addOrderBy(`"${ALIAS}"."id"`, 'ASC')
      .limit(limit)
      .getRawMany<RawCustomerPageRow>();

    const records = rows.map((row): CustomerRecord => ({
      id: row.id,
      firstName: row.first_name,
      lastName: row.last_name,
      email: row.email,
      country: row.country,
      createdAt: row.created_at,
    }));
    const lastRow = rows.at(-1);
    return {
      records,
      last:
        lastRow === undefined
          ? null
          : { createdAt: lastRow.cursor_created_at, id: lastRow.id },
    };
  }

  private buildFilteredQuery(
    criteria: CustomerCriteria,
  ): SelectQueryBuilder<Customer> {
    const query = this.repository.createQueryBuilder(ALIAS);

    if (criteria.country !== undefined) {
      query.andWhere(`${ALIAS}.country = :country`, {
        country: criteria.country,
      });
    }
    if (criteria.firstName !== undefined) {
      query.andWhere(`${ALIAS}.firstName ILIKE :firstNamePattern ESCAPE '\\'`, {
        firstNamePattern: containsPattern(criteria.firstName),
      });
    }
    if (criteria.lastName !== undefined) {
      query.andWhere(`${ALIAS}.lastName ILIKE :lastNamePattern ESCAPE '\\'`, {
        lastNamePattern: containsPattern(criteria.lastName),
      });
    }
    if (criteria.createdAtFrom !== undefined) {
      query.andWhere(`${ALIAS}.createdAt >= :createdAtFrom`, {
        createdAtFrom: criteria.createdAtFrom,
      });
    }
    if (criteria.createdAtBefore !== undefined) {
      query.andWhere(`${ALIAS}.createdAt < :createdAtBefore`, {
        createdAtBefore: criteria.createdAtBefore,
      });
    }

    return query;
  }
}
