import { createHash } from 'node:crypto';
import {
  type CustomerFilters,
  toCustomerCriteria,
} from '../customers/customer-filters.js';

/**
 * Normalized export filters: the form stored in `exports.filters` and the
 * input of `exports.filters_hash`.
 *
 * Normalization rules:
 * - `country` is trimmed. Case is kept: the match is case-sensitive.
 * - `firstName` and `lastName` are trimmed. Case is kept as sent (the
 *   Worker receives the original values); the match itself ignores case.
 * - Absent (`undefined`) and `null` filters are dropped, so `{}`,
 *   `{ country: null }` and `{ country: undefined }` are the same request.
 * - Dates are kept as given: they are validated as strict `YYYY-MM-DD`
 *   calendar dates (UTC, inclusive whole days), which is already canonical.
 * - Unknown properties are rejected before normalization (request DTO).
 *
 * The result is validated with the Customers module's own filter rules
 * ({@link toCustomerCriteria}), so a stored export always holds filters the
 * customer query accepts. That throws `InvalidCustomerFiltersError`.
 */
export type NormalizedExportFilters = CustomerFilters;

export interface ExportFiltersInput {
  country?: string | null;
  firstName?: string | null;
  lastName?: string | null;
  createdAtFrom?: string | null;
  createdAtTo?: string | null;
}

export function normalizeExportFilters(
  input: ExportFiltersInput,
): NormalizedExportFilters {
  const normalized: NormalizedExportFilters = {};

  if (input.country !== undefined && input.country !== null) {
    normalized.country = input.country.trim();
  }
  if (input.firstName !== undefined && input.firstName !== null) {
    normalized.firstName = input.firstName.trim();
  }
  if (input.lastName !== undefined && input.lastName !== null) {
    normalized.lastName = input.lastName.trim();
  }
  if (input.createdAtFrom !== undefined && input.createdAtFrom !== null) {
    normalized.createdAtFrom = input.createdAtFrom;
  }
  if (input.createdAtTo !== undefined && input.createdAtTo !== null) {
    normalized.createdAtTo = input.createdAtTo;
  }

  // Throws InvalidCustomerFiltersError for a blank country / firstName /
  // lastName, impossible dates
  // or createdAtFrom later than createdAtTo.
  toCustomerCriteria(normalized);

  return normalized;
}

/**
 * Canonical JSON of normalized filters: keys in sorted order, no whitespace.
 * Filters are a flat object of strings, so sorting the top-level keys is
 * enough to make the serialization deterministic.
 */
export function canonicalizeExportFilters(
  filters: NormalizedExportFilters,
): string {
  const entries = Object.entries(filters)
    .filter(([, value]) => value !== undefined)
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  return JSON.stringify(Object.fromEntries(entries));
}

/** Hex-encoded SHA-256 of the canonical JSON of normalized filters. */
export function computeFiltersHash(filters: NormalizedExportFilters): string {
  return createHash('sha256')
    .update(canonicalizeExportFilters(filters), 'utf8')
    .digest('hex');
}
