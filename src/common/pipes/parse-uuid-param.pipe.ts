import { BadRequestException, type PipeTransform } from '@nestjs/common';
import { UUID_PATTERN } from '../http/uuid.js';

/**
 * Validates a UUID route parameter and returns it in lower case.
 * Anything else is 400, before the database is queried.
 */
export class ParseUuidParamPipe implements PipeTransform<string, string> {
  constructor(private readonly name: string) {}

  transform(value: string): string {
    if (!UUID_PATTERN.test(value)) {
      throw new BadRequestException(`${this.name} must be a UUID.`);
    }
    return value.toLowerCase();
  }
}
