import {
  type BeforeApplicationShutdown,
  Injectable,
  Logger,
  type OnApplicationBootstrap,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { errorMessage } from '../../../common/error-message.js';
import type { ExportDispatchConfig } from '../../../config/configuration.js';
import { ExportsRepository } from '../exports.repository.js';
import {
  ExportDispatchError,
  ExportDispatchService,
} from './export-dispatch.service.js';
import { ExportJobPublisher } from './export-job.publisher.js';

/** Exports published per run. */
const BATCH_SIZE = 100;
/** Younger exports are left to the request that created them. */
const MIN_AGE_MS = 5_000;

/**
 * Retryable dispatch: every EXPORT_DISPATCH_RETRY_INTERVAL_MS, publishes the
 * jobs of Pending exports that have no `dispatched_at` (their publish failed,
 * or the process stopped between insert and publish), so an export is not
 * left Pending forever. Several API instances may run this at once: rows
 * locked by another instance are skipped.
 *
 * Runs are sequential (the next one is scheduled when the previous ends)
 * and skipped while RabbitMQ is disconnected.
 */
@Injectable()
export class ExportDispatchRetryTask
  implements OnApplicationBootstrap, BeforeApplicationShutdown
{
  private readonly logger = new Logger(ExportDispatchRetryTask.name);
  private readonly intervalMs: number;
  private timer: NodeJS.Timeout | null = null;
  private running: Promise<unknown> | null = null;
  private stopped = false;

  constructor(
    configService: ConfigService,
    private readonly exportsRepository: ExportsRepository,
    private readonly dispatchService: ExportDispatchService,
    private readonly publisher: ExportJobPublisher,
  ) {
    this.intervalMs =
      configService.getOrThrow<ExportDispatchConfig>(
        'exportDispatch',
      ).retryIntervalMs;
  }

  onApplicationBootstrap(): void {
    this.scheduleNextRun();
  }

  async beforeApplicationShutdown(): Promise<void> {
    this.stopped = true;
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    await this.running;
  }

  /**
   * One retry pass. Never throws: failures are logged and the next run
   * tries again. Returns how many jobs it published.
   */
  async runOnce(): Promise<number> {
    if (!this.publisher.isReady()) {
      return 0;
    }
    let published = 0;
    try {
      const ids = await this.exportsRepository.findUndispatchedPendingIds(
        MIN_AGE_MS,
        BATCH_SIZE,
      );
      for (const id of ids) {
        if (this.stopped) {
          break;
        }
        if (await this.dispatchService.dispatch(id, { skipLocked: true })) {
          published++;
        }
      }
    } catch (error) {
      const message = errorMessage(error);
      if (error instanceof ExportDispatchError) {
        this.logger.warn(`Dispatch retry stopped for this run: ${message}`);
      } else {
        this.logger.error(`Dispatch retry failed: ${message}`);
      }
    }
    if (published > 0) {
      this.logger.log(`Published ${published} undispatched export job(s).`);
    }
    return published;
  }

  private scheduleNextRun(): void {
    if (this.stopped) {
      return;
    }
    this.timer = setTimeout(() => {
      this.timer = null;
      this.running = this.runOnce().finally(() => {
        this.running = null;
        this.scheduleNextRun();
      });
    }, this.intervalMs);
  }
}
