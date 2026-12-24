import { BadRequestException } from '@nestjs/common';
import type { Request } from 'express';

/**
 * Returns the value of a header that must appear at most once, or `undefined`
 * when it is absent. Node.js joins repeated custom headers with ", ", which
 * would make two keys look like one, so `headersDistinct` is used to reject
 * repeated headers instead. Node.js already trims surrounding whitespace.
 */
export function readSingleHeader(
  request: Request,
  name: string,
): string | undefined {
  const values = request.headersDistinct[name.toLowerCase()];
  if (values === undefined || values.length === 0) {
    return undefined;
  }
  if (values.length > 1) {
    throw new BadRequestException(`${name} header must be sent only once.`);
  }
  return values[0];
}
