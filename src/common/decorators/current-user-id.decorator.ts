import {
  BadRequestException,
  createParamDecorator,
  type ExecutionContext,
  UnauthorizedException,
} from '@nestjs/common';
import type { Request } from 'express';
import { readSingleHeader } from '../http/single-header.js';
import { UUID_PATTERN } from '../http/uuid.js';

export const USER_ID_HEADER = 'X-User-Id';

/**
 * The id of the user making the request (lower-case UUID).
 *
 * PLACEHOLDER IDENTITY: the project has no authentication yet, so the user
 * id is taken from the `X-User-Id` header as-is and is NOT verified. Replace
 * this decorator with one that reads an authenticated principal once
 * authentication exists; callers only depend on receiving a user id.
 *
 * - Missing header: 401.
 * - Repeated header or a value that is not a UUID: 400.
 */
export const CurrentUserId = createParamDecorator(
  (_data: unknown, context: ExecutionContext): string => {
    const request = context.switchToHttp().getRequest<Request>();
    const value = readSingleHeader(request, USER_ID_HEADER);

    if (value === undefined || value === '') {
      throw new UnauthorizedException(`${USER_ID_HEADER} header is required.`);
    }
    if (!UUID_PATTERN.test(value)) {
      throw new BadRequestException(`${USER_ID_HEADER} must be a UUID.`);
    }
    return value.toLowerCase();
  },
);
