import { Injectable } from '@nestjs/common';
import { RabbitMqPublishError } from '../../../infrastructure/rabbitmq/rabbitmq.errors.js';
import {
  type DispatchLockOptions,
  ExportsRepository,
} from '../exports.repository.js';
import { ExportJobPublisher } from './export-job.publisher.js';

/** The export job could not be published; the export stays undispatched. */
export class ExportDispatchError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = 'ExportDispatchError';
  }
}

/**
 * Publishes an export's job to RabbitMQ at most once per successful
 * dispatch, recording it in `exports.dispatched_at` (see
 * ExportsRepository.dispatchOnce for the locking).
 */
@Injectable()
export class ExportDispatchService {
  constructor(
    private readonly exportsRepository: ExportsRepository,
    private readonly publisher: ExportJobPublisher,
  ) {}

  /**
   * Returns true if this call published the job, false if there was nothing
   * to publish (already dispatched, not Pending, or locked with
   * `skipLocked`). Throws ExportDispatchError if publishing failed; database
   * errors propagate unchanged.
   */
  async dispatch(
    exportId: string,
    options: DispatchLockOptions = { skipLocked: false },
  ): Promise<boolean> {
    try {
      return await this.exportsRepository.dispatchOnce(exportId, options, () =>
        this.publisher.publish(exportId),
      );
    } catch (error) {
      if (error instanceof RabbitMqPublishError) {
        throw new ExportDispatchError(
          `Export ${exportId} could not be published: ${error.message}`,
          { cause: error },
        );
      }
      throw error;
    }
  }
}
