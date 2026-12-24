import { randomUUID } from 'node:crypto';
import {
  type BeforeApplicationShutdown,
  Injectable,
  Logger,
  type OnApplicationBootstrap,
  type OnApplicationShutdown,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import {
  type Channel,
  type ChannelModel,
  type ConfirmChannel,
  connect,
  type ConsumeMessage,
  type Message,
  type Options,
  type RecoveringChannelModel,
} from 'amqplib';
import { errorMessage } from '../../common/error-message.js';
import type { RabbitMqConfig } from '../../config/configuration.js';
import { RabbitMqPublishError } from './rabbitmq.errors.js';
import { assertTopology } from './rabbitmq.topology.js';

/** Shown in the RabbitMQ management UI for this connection. */
const CONNECTION_NAME = 'async-csv-export';
/** How long startup waits for the first connection before going on. */
const STARTUP_CONNECT_TIMEOUT_MS = 5_000;
/**
 * How long shutdown waits, after aborting the handlers that are still
 * running, for them to settle their messages.
 */
const SHUTDOWN_ABORT_GRACE_MS = 10_000;
const RECONNECT_INITIAL_DELAY_MS = 1_000;
const RECONNECT_MAX_DELAY_MS = 30_000;

/**
 * How a handled message is settled: `ack` removes it from the queue;
 * `requeue` returns it to the queue (nack with requeue) so that it is
 * delivered again, for a message whose outcome could not be made durable
 * (e.g. a retry or dead-letter publish was not confirmed).
 */
export type RabbitMqSettlement = 'ack' | 'requeue';

/**
 * A queue consumer. Messages are acknowledged manually, only after `handle`
 * has settled:
 * - `handle` resolves (with nothing or `ack`): the message is acknowledged.
 * - `handle` resolves with `requeue`: nack with requeue; RabbitMQ delivers
 *   it again (to this or another consumer).
 * - `handle` throws: the message is rejected without requeue (last resort
 *   for unexpected errors: `exports.jobs` has no dead-letter exchange, so
 *   RabbitMQ drops it; the error is logged). The export worker's consumer
 *   catches its errors itself and publishes dead letters explicitly.
 *
 * `signal` is aborted when shutdown has waited RABBITMQ_SHUTDOWN_TIMEOUT_MS
 * for the handler: it should then stop, record its outcome and settle.
 */
export interface RabbitMqConsumer {
  /** Name used in logs. */
  readonly name: string;
  readonly queue: string;
  handle(
    message: ConsumeMessage,
    signal: AbortSignal,
  ): Promise<RabbitMqSettlement | void> | RabbitMqSettlement | void;
}

/** Declares additional topology on a channel (see addTopology). */
export type RabbitMqTopology = (channel: Channel) => Promise<void>;

interface ActiveConsumer {
  channel: Channel;
  consumerTag: string;
}

/**
 * The application's single RabbitMQ connection.
 *
 * - Connects at startup and reconnects with exponential backoff whenever the
 *   connection is lost (amqplib connection recovery). Startup does not fail
 *   when the broker is down; publishing fails fast until it is back.
 * - On every (re)connect: declares the topology, opens a confirm channel for
 *   publishing and one channel per registered consumer (with prefetch).
 * - Publishing waits for the broker's publisher confirm, so a resolved
 *   {@link publish} means the broker has taken responsibility for the
 *   message. Messages are persistent and mandatory (unroutable -> error).
 * - On shutdown: stops consuming, waits for messages being handled (up to
 *   RABBITMQ_SHUTDOWN_TIMEOUT_MS, then aborts their handlers and waits a
 *   little longer), then closes the channels and the connection.
 */
@Injectable()
export class RabbitMqConnection
  implements
    OnApplicationBootstrap,
    BeforeApplicationShutdown,
    OnApplicationShutdown
{
  private readonly logger = new Logger(RabbitMqConnection.name);
  private readonly config: RabbitMqConfig;

  private connection: RecoveringChannelModel | null = null;
  /** The live underlying connection; null while disconnected. */
  private model: ChannelModel | null = null;
  private publishChannel: ConfirmChannel | null = null;
  private activeConsumers: ActiveConsumer[] = [];
  private readonly consumers: RabbitMqConsumer[] = [];
  private readonly topologies: RabbitMqTopology[] = [];
  /** Publishes waiting for a possible `basic.return`, by message id. */
  private readonly pendingReturns = new Map<string, (reason: string) => void>();
  /** Underlying connections that have closed (set by their `close` event). */
  private readonly closedModels = new WeakSet<ChannelModel>();
  /** Channels closed on purpose (shutdown): their close is not a failure. */
  private readonly closedChannels = new WeakSet<Channel>();

  /** Messages being handled, each with the controller of its signal. */
  private readonly inFlight = new Set<AbortController>();
  private drainWaiters: (() => void)[] = [];
  private consuming = true;
  private closing = false;

  constructor(configService: ConfigService) {
    this.config = configService.getOrThrow<RabbitMqConfig>('rabbitmq');
  }

  /** True when a message can be published right now. */
  isConnected(): boolean {
    return this.publishChannel !== null && !this.closing;
  }

  /**
   * Registers additional topology (e.g. the worker's retry queues), declared
   * after the base topology on every (re)connect. Register it before the
   * application bootstraps (onModuleInit); if a connection already exists it
   * is declared on it right away.
   */
  addTopology(topology: RabbitMqTopology): void {
    this.topologies.push(topology);
    const model = this.model;
    if (model !== null) {
      this.declare(model, [topology]).catch((error: unknown) => {
        this.logger.error(
          `Could not declare RabbitMQ topology: ${errorMessage(error)}. Reconnecting.`,
        );
        this.closeModel(model);
      });
    }
  }

  /**
   * Registers a consumer. It starts on the current connection (if any) and
   * again after every reconnect, until shutdown.
   */
  addConsumer(consumer: RabbitMqConsumer): void {
    this.consumers.push(consumer);
    const model = this.model;
    if (model !== null && this.consuming) {
      this.startConsumer(model, consumer).then(
        (active) => this.activeConsumers.push(active),
        (error: unknown) => {
          this.logger.error(
            `Could not start consumer ${consumer.name}: ${errorMessage(error)}. Reconnecting.`,
          );
          this.closeModel(model);
        },
      );
    }
  }

  /**
   * Publishes a persistent message and waits for the broker to confirm it.
   * Throws {@link RabbitMqPublishError} when there is no connection, the
   * message is unroutable or rejected, the channel closes first, or the
   * confirm does not arrive within RABBITMQ_PUBLISH_TIMEOUT_MS. After a
   * timeout or a closed channel the message may still have been delivered.
   */
  publish(
    exchange: string,
    routingKey: string,
    content: Buffer,
    options: Options.Publish = {},
  ): Promise<void> {
    const channel = this.publishChannel;
    if (channel === null || this.closing) {
      return Promise.reject(
        new RabbitMqPublishError('RabbitMQ is not connected.'),
      );
    }
    const messageId =
      typeof options.messageId === 'string' ? options.messageId : randomUUID();
    const timeoutMs = this.config.publishTimeoutMs;

    return new Promise<void>((resolve, reject) => {
      let settled = false;
      const finish = (error?: RabbitMqPublishError): void => {
        if (settled) {
          return;
        }
        settled = true;
        clearTimeout(timer);
        this.pendingReturns.delete(messageId);
        if (error === undefined) {
          resolve();
        } else {
          reject(error);
        }
      };
      const timer = setTimeout(
        () =>
          finish(
            new RabbitMqPublishError(
              `No publisher confirm within ${timeoutMs} ms.`,
            ),
          ),
        timeoutMs,
      );
      // The broker sends basic.return before the confirm of an unroutable
      // mandatory message, so this wins over the (positive) confirm.
      this.pendingReturns.set(messageId, (reason) =>
        finish(
          new RabbitMqPublishError(
            `Message was returned by the broker: ${reason}.`,
          ),
        ),
      );

      try {
        channel.publish(
          exchange,
          routingKey,
          content,
          { ...options, messageId, persistent: true, mandatory: true },
          (error: unknown) =>
            finish(
              error
                ? new RabbitMqPublishError(
                    'The broker did not confirm the message.',
                    {
                      cause: error,
                    },
                  )
                : undefined,
            ),
        );
      } catch (error) {
        finish(
          new RabbitMqPublishError('Could not publish the message.', {
            cause: error,
          }),
        );
      }
    });
  }

  async onApplicationBootstrap(): Promise<void> {
    const { host, port, vhost } = this.config;
    const connection = await connect(
      {
        protocol: 'amqp',
        hostname: host,
        port,
        username: this.config.user,
        password: this.config.password,
        vhost,
      },
      {
        clientProperties: { connection_name: CONNECTION_NAME },
        recovery: {
          waitForConnect: false,
          initialDelay: RECONNECT_INITIAL_DELAY_MS,
          maxDelay: RECONNECT_MAX_DELAY_MS,
          maxRetries: Infinity,
          setup: (model: ChannelModel) => this.setup(model),
        },
      },
    );
    this.connection = connection;
    const target = `${host}:${port} (vhost "${vhost}")`;

    // An `error` listener is required: without one the process would exit.
    connection.on('error', (error: Error) =>
      this.logger.warn(`RabbitMQ connection error: ${error.message}`),
    );
    connection.on('connect', () =>
      this.logger.log(`Connected to RabbitMQ at ${target}.`),
    );
    connection.on('disconnect', (error: Error) =>
      this.logger.warn(`Disconnected from RabbitMQ: ${error.message}`),
    );
    connection.on(
      'reconnect-scheduled',
      (info: { attempt: number; delay: number; error: Error }) =>
        this.logger.warn(
          `RabbitMQ at ${target} is unavailable (${info.error.message}). ` +
            `Retry ${info.attempt} in ${Math.round(info.delay)} ms.`,
        ),
    );
    connection.on('reconnect-failed', (error: Error) =>
      this.logger.error(`RabbitMQ recovery gave up: ${error.message}`),
    );
    connection.on('blocked', (reason: string) =>
      this.logger.warn(`RabbitMQ blocked the connection: ${reason}`),
    );
    connection.on('unblocked', () =>
      this.logger.log('RabbitMQ unblocked the connection.'),
    );
    connection.on('handler-error', (error: Error, event: string) =>
      this.logger.error(
        `Error in RabbitMQ "${event}" listener: ${error.message}`,
      ),
    );

    // Wait a little for the first connection, so the topology exists before
    // the API starts accepting requests, but do not fail startup without it.
    const firstConnect = connection.waitForConnect().then(
      () => true,
      () => false,
    );
    let timer: NodeJS.Timeout | undefined;
    const timedOut = new Promise<false>((resolve) => {
      timer = setTimeout(() => resolve(false), STARTUP_CONNECT_TIMEOUT_MS);
    });
    const connected = await Promise.race([firstConnect, timedOut]);
    clearTimeout(timer);
    if (!connected) {
      this.logger.warn(
        `RabbitMQ at ${target} is not reachable yet. Starting without it; ` +
          'reconnecting in the background. Exports cannot be scheduled until it is.',
      );
    }
  }

  /**
   * Stops consuming (no new deliveries) and waits for messages that are
   * being handled. Handlers still running after RABBITMQ_SHUTDOWN_TIMEOUT_MS
   * are aborted and given SHUTDOWN_ABORT_GRACE_MS more to settle.
   */
  async beforeApplicationShutdown(): Promise<void> {
    this.consuming = false;
    const consumers = this.activeConsumers;
    this.activeConsumers = [];
    await Promise.all(
      consumers.map(({ channel, consumerTag }) =>
        channel.cancel(consumerTag).catch(() => undefined),
      ),
    );
    await this.waitForInFlight();

    // Close the consumer channels before the connection. amqplib buffers
    // each channel separately, so a connection close can reach the broker
    // before acknowledgements that were just sent, and the broker would then
    // redeliver those messages. A channel close is ordered after its own
    // acknowledgements, and waits for the broker's reply.
    await Promise.all(
      consumers.map(({ channel }) => {
        this.closedChannels.add(channel);
        return channel.close().catch(() => undefined);
      }),
    );
  }

  /** Closes the channels and the connection (also stops reconnecting). */
  async onApplicationShutdown(): Promise<void> {
    this.closing = true;
    this.publishChannel = null;
    const connection = this.connection;
    this.connection = null;
    if (connection === null) {
      return;
    }
    try {
      await connection.close();
      this.logger.log('RabbitMQ connection closed.');
    } catch (error) {
      this.logger.warn(
        `Error while closing the RabbitMQ connection: ${errorMessage(error)}`,
      );
    } finally {
      this.model = null;
    }
  }

  /**
   * Runs after every successful (re)connect, before the connection is used.
   * If it throws, amqplib closes the connection and tries again later.
   */
  private async setup(model: ChannelModel): Promise<void> {
    model.once('close', () => {
      this.closedModels.add(model);
      if (this.model === model) {
        this.model = null;
        this.publishChannel = null;
        this.activeConsumers = [];
      }
    });

    await this.declare(model, [assertTopology, ...this.topologies]);

    const publishChannel = await model.createConfirmChannel();
    this.watchChannel(model, publishChannel, 'publish');
    publishChannel.on('return', (message: Message) =>
      this.onReturn(model, message),
    );

    const activeConsumers: ActiveConsumer[] = [];
    if (this.consuming) {
      for (const consumer of this.consumers) {
        activeConsumers.push(await this.startConsumer(model, consumer));
      }
    }

    this.model = model;
    this.publishChannel = publishChannel;
    this.activeConsumers = activeConsumers;
  }

  /** Declarations use their own channel: a failed one closes the channel. */
  private async declare(
    model: ChannelModel,
    topologies: readonly RabbitMqTopology[],
  ): Promise<void> {
    const topologyChannel = await model.createChannel();
    topologyChannel.on('error', (error: Error) =>
      this.logger.error(`RabbitMQ topology error: ${error.message}`),
    );
    for (const topology of topologies) {
      await topology(topologyChannel);
    }
    await topologyChannel.close();
  }

  private async startConsumer(
    model: ChannelModel,
    consumer: RabbitMqConsumer,
  ): Promise<ActiveConsumer> {
    const channel = await model.createChannel();
    this.watchChannel(model, channel, `consumer ${consumer.name}`);
    // Per-consumer limit of unacknowledged messages.
    await channel.prefetch(this.config.prefetch);
    const { consumerTag } = await channel.consume(
      consumer.queue,
      (message) => this.onDelivery(model, channel, consumer, message),
      { noAck: false },
    );
    this.logger.log(
      `Consumer ${consumer.name} is consuming "${consumer.queue}" (prefetch ${this.config.prefetch}).`,
    );
    return { channel, consumerTag };
  }

  /**
   * A channel can close while its connection stays open (for example after
   * a channel-level error). Reconnecting is the simplest way to get every
   * channel and consumer back, so the connection is closed and recovered.
   */
  private watchChannel(
    model: ChannelModel,
    channel: Channel,
    name: string,
  ): void {
    channel.on('error', (error: Error) =>
      this.logger.warn(`RabbitMQ ${name} channel error: ${error.message}`),
    );
    channel.on('handler-error', (error: Error, event: string) =>
      this.logger.error(
        `Error in RabbitMQ ${name} channel "${event}" listener: ${error.message}`,
      ),
    );
    channel.on('close', () => {
      // When the whole connection is lost, its channels close first and the
      // connection right after: check on the next turn of the event loop.
      setImmediate(() => {
        if (
          this.closing ||
          this.closedModels.has(model) ||
          this.closedChannels.has(channel)
        ) {
          return;
        }
        this.logger.warn(
          `RabbitMQ ${name} channel closed unexpectedly. Reconnecting.`,
        );
        this.closeModel(model);
      });
    });
  }

  private closeModel(model: ChannelModel): void {
    if (this.model === model) {
      this.model = null;
      this.publishChannel = null;
      this.activeConsumers = [];
    }
    model.close().catch(() => undefined);
  }

  /**
   * A mandatory message came back unroutable: the publish fails, and since
   * every route is declared on connect, the topology must have been removed
   * (e.g. the queue was deleted). Reconnecting declares it again.
   */
  private onReturn(model: ChannelModel, message: Message): void {
    const messageId: unknown = message.properties.messageId;
    const fields = message.fields as { replyText?: unknown };
    const reason =
      typeof fields.replyText === 'string' ? fields.replyText : 'unroutable';
    if (typeof messageId === 'string') {
      this.pendingReturns.get(messageId)?.(reason);
    }
    if (!this.closing && this.model === model) {
      this.logger.warn(
        `RabbitMQ returned a message as unroutable (${reason}). ` +
          'Reconnecting to declare the topology again.',
      );
      this.closeModel(model);
    }
  }

  private onDelivery(
    model: ChannelModel,
    channel: Channel,
    consumer: RabbitMqConsumer,
    message: ConsumeMessage | null,
  ): void {
    if (message === null) {
      // The broker cancelled the consumer, e.g. the queue was deleted.
      if (!this.closing && this.consuming) {
        this.logger.warn(
          `Consumer ${consumer.name} was cancelled by RabbitMQ. Reconnecting.`,
        );
        this.closeModel(model);
      }
      return;
    }
    const controller = new AbortController();
    this.inFlight.add(controller);
    void this.handleDelivery(
      channel,
      consumer,
      message,
      controller.signal,
    ).finally(() => {
      this.inFlight.delete(controller);
      if (this.inFlight.size === 0) {
        this.drainWaiters.splice(0).forEach((resolve) => resolve());
      }
    });
  }

  /**
   * Never rejects: every outcome ends in an ack, a nack (with or without
   * requeue) or a log line.
   */
  private async handleDelivery(
    channel: Channel,
    consumer: RabbitMqConsumer,
    message: ConsumeMessage,
    signal: AbortSignal,
  ): Promise<void> {
    let settlement: RabbitMqSettlement | 'reject';
    try {
      settlement = (await consumer.handle(message, signal)) ?? 'ack';
    } catch (error) {
      settlement = 'reject';
      this.logger.error(
        `Consumer ${consumer.name} failed to handle message ` +
          `${String(message.properties.messageId)}: ${errorMessage(error)}. ` +
          'The message is rejected without requeue.',
      );
    }
    try {
      if (settlement === 'ack') {
        channel.ack(message);
      } else if (settlement === 'requeue') {
        this.logger.warn(
          `Consumer ${consumer.name} requeued message ` +
            `${String(message.properties.messageId)}.`,
        );
        channel.nack(message, false, true);
      } else {
        channel.nack(message, false, false);
      }
    } catch (error) {
      // The channel closed meanwhile: RabbitMQ redelivers the message.
      this.logger.warn(
        `Could not settle message ${String(message.properties.messageId)} ` +
          `(${errorMessage(error)}); RabbitMQ will redeliver it.`,
      );
    }
  }

  private async waitForInFlight(): Promise<void> {
    if (await this.waitForDrain(this.config.shutdownTimeoutMs)) {
      return;
    }
    this.logger.warn(
      `${this.inFlight.size} message(s) still being handled after ` +
        `${this.config.shutdownTimeoutMs} ms; aborting their handlers.`,
    );
    this.inFlight.forEach((controller) => controller.abort());
    if (await this.waitForDrain(SHUTDOWN_ABORT_GRACE_MS)) {
      return;
    }
    this.logger.warn(
      `${this.inFlight.size} message(s) were still being handled at shutdown; ` +
        'RabbitMQ will redeliver them.',
    );
  }

  /** Resolves true once no message is being handled, false on timeout. */
  private async waitForDrain(timeoutMs: number): Promise<boolean> {
    if (this.inFlight.size === 0) {
      return true;
    }
    let timer: NodeJS.Timeout | undefined;
    const drained = new Promise<boolean>((resolve) =>
      this.drainWaiters.push(() => resolve(true)),
    );
    const timedOut = new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(false), timeoutMs);
    });
    const done = await Promise.race([drained, timedOut]);
    clearTimeout(timer);
    return done;
  }
}
