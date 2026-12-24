import {
  BadRequestException,
  createParamDecorator,
  type ExecutionContext,
} from '@nestjs/common';
import type { Request } from 'express';
import { readSingleHeader } from '../../common/http/single-header.js';

export const IDEMPOTENCY_KEY_HEADER = 'Idempotency-Key';

/** Matches the `exports.idempotency_key` column length. */
export const MAX_IDEMPOTENCY_KEY_LENGTH = 255;

// Printable US-ASCII (space allowed inside the key; Node.js trims the ends).
const IDEMPOTENCY_KEY_PATTERN = /^[\x20-\x7e]+$/;

/**
 * The optional `Idempotency-Key` header, or `null` when it is absent.
 *
 * - Absent: `null`; the request is not idempotent and always creates a new
 *   export (NULL keys never conflict in the unique index).
 * - Blank (empty or whitespace only): 400.
 * - Sent more than once: 400.
 * - Longer than 255 characters or not printable ASCII: 400.
 * - Otherwise used exactly as sent (case-sensitive), scoped to the user.
 */
export const IdempotencyKey = createParamDecorator(
  (_data: unknown, context: ExecutionContext): string | null => {
    const request = context.switchToHttp().getRequest<Request>();
    const value = readSingleHeader(request, IDEMPOTENCY_KEY_HEADER);

    if (value === undefined) {
      return null;
    }
    if (value.trim() === '') {
      throw new BadRequestException(
        `${IDEMPOTENCY_KEY_HEADER} header must not be blank.`,
      );
    }
    if (value.length > MAX_IDEMPOTENCY_KEY_LENGTH) {
      throw new BadRequestException(
        `${IDEMPOTENCY_KEY_HEADER} must be at most ${MAX_IDEMPOTENCY_KEY_LENGTH} characters.`,
      );
    }
    if (!IDEMPOTENCY_KEY_PATTERN.test(value)) {
      throw new BadRequestException(
        `${IDEMPOTENCY_KEY_HEADER} must contain only printable ASCII characters.`,
      );
    }
    return value;
  },
);
