/**
 * Customer filters as they appear in an export request
 * (`{ country, firstName, lastName, createdAtFrom, createdAtTo }`). Every
 * filter is optional.
 *
 * - `country`: exact, case-sensitive match on `customers.country`.
 * - `firstName` / `lastName`: case-insensitive substring match on
 *   `customers.first_name` / `customers.last_name` (`ILIKE '%value%'`, with
 *   `%`, `_` and `\` in the value matched literally).
 * - `createdAtFrom` / `createdAtTo`: calendar dates in `YYYY-MM-DD` format,
 *   interpreted in UTC. Both bounds are inclusive whole days, so
 *   `createdAtTo: '2026-11-05'` includes every customer created on that day.
 */
export interface CustomerFilters {
  country?: string;
  firstName?: string;
  lastName?: string;
  createdAtFrom?: string;
  createdAtTo?: string;
}

/**
 * Database-level criteria derived from {@link CustomerFilters}.
 * The created_at range is half-open: `[createdAtFrom, createdAtBefore)`.
 * An exclusive upper bound avoids losing rows to millisecond rounding:
 * PostgreSQL stores microseconds, JavaScript dates only milliseconds.
 */
export interface CustomerCriteria {
  country?: string;
  /** Substring, matched case-insensitively. */
  firstName?: string;
  /** Substring, matched case-insensitively. */
  lastName?: string;
  createdAtFrom?: Date;
  createdAtBefore?: Date;
}

/** Thrown when customer filters are malformed or contradictory. */
export class InvalidCustomerFiltersError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'InvalidCustomerFiltersError';
  }
}

const DATE_ONLY_PATTERN = /^(\d{4})-(\d{2})-(\d{2})$/;
const ONE_DAY_MS = 24 * 60 * 60 * 1000;

/** Parses a `YYYY-MM-DD` calendar date to midnight UTC of that day. */
function parseUtcDate(name: string, value: string): Date {
  const match = DATE_ONLY_PATTERN.exec(value);
  if (match === null) {
    throw new InvalidCustomerFiltersError(
      `${name} must be a date in YYYY-MM-DD format.`,
    );
  }
  const [, year, month, day] = match.map(Number);
  const date = new Date(Date.UTC(year, month - 1, day));
  // Date.UTC rolls over invalid days (e.g. 2026-02-30 -> 2026-03-02).
  if (
    date.getUTCFullYear() !== year ||
    date.getUTCMonth() !== month - 1 ||
    date.getUTCDate() !== day
  ) {
    throw new InvalidCustomerFiltersError(`${name} is not a valid date.`);
  }
  return date;
}

/** Converts export filters into database criteria. */
export function toCustomerCriteria(filters: CustomerFilters): CustomerCriteria {
  const criteria: CustomerCriteria = {};

  if (filters.country !== undefined) {
    if (filters.country.trim() === '') {
      throw new InvalidCustomerFiltersError('country must not be empty.');
    }
    criteria.country = filters.country;
  }

  if (filters.firstName !== undefined) {
    if (filters.firstName.trim() === '') {
      throw new InvalidCustomerFiltersError('firstName must not be empty.');
    }
    criteria.firstName = filters.firstName;
  }

  if (filters.lastName !== undefined) {
    if (filters.lastName.trim() === '') {
      throw new InvalidCustomerFiltersError('lastName must not be empty.');
    }
    criteria.lastName = filters.lastName;
  }

  if (filters.createdAtFrom !== undefined) {
    criteria.createdAtFrom = parseUtcDate(
      'createdAtFrom',
      filters.createdAtFrom,
    );
  }

  if (filters.createdAtTo !== undefined) {
    const lastDay = parseUtcDate('createdAtTo', filters.createdAtTo);
    criteria.createdAtBefore = new Date(lastDay.getTime() + ONE_DAY_MS);
  }

  if (
    criteria.createdAtFrom !== undefined &&
    criteria.createdAtBefore !== undefined &&
    criteria.createdAtFrom >= criteria.createdAtBefore
  ) {
    throw new InvalidCustomerFiltersError(
      'createdAtFrom must not be later than createdAtTo.',
    );
  }

  return criteria;
}
