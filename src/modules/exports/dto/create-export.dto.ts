import { Type } from 'class-transformer';
import {
  IsDefined,
  IsObject,
  IsOptional,
  IsString,
  Matches,
  MaxLength,
  ValidateNested,
} from 'class-validator';

const DATE_ONLY_PATTERN = /^\d{4}-\d{2}-\d{2}$/;

/** Matches the `customers.country` column length. */
export const MAX_COUNTRY_LENGTH = 100;

/** Matches the `customers.first_name` / `customers.last_name` column length. */
export const MAX_NAME_LENGTH = 100;

/**
 * Export filters. Every filter is optional; `null` means "not set".
 * Calendar validity (e.g. 2026-02-30), the date range order and a blank
 * country, firstName or lastName are checked during normalization with the Customers module's rules.
 */
export class ExportFiltersDto {
  @IsOptional()
  @IsString()
  @MaxLength(MAX_COUNTRY_LENGTH)
  country?: string | null;

  /** Case-insensitive substring of the customer's first name. */
  @IsOptional()
  @IsString()
  @MaxLength(MAX_NAME_LENGTH)
  firstName?: string | null;

  /** Case-insensitive substring of the customer's last name. */
  @IsOptional()
  @IsString()
  @MaxLength(MAX_NAME_LENGTH)
  lastName?: string | null;

  @IsOptional()
  @IsString()
  @Matches(DATE_ONLY_PATTERN, {
    message: 'createdAtFrom must be a date in YYYY-MM-DD format',
  })
  createdAtFrom?: string | null;

  @IsOptional()
  @IsString()
  @Matches(DATE_ONLY_PATTERN, {
    message: 'createdAtTo must be a date in YYYY-MM-DD format',
  })
  createdAtTo?: string | null;
}

/** Body of `POST /exports`. `filters` is required; `{}` exports everything. */
export class CreateExportDto {
  @IsDefined()
  @IsObject()
  @ValidateNested()
  @Type(() => ExportFiltersDto)
  filters: ExportFiltersDto;
}
