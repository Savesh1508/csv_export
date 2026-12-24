import type { Channel } from 'amqplib';

/**
 * RabbitMQ topology of the application. Every name is declared here, and
 * {@link assertTopology} creates it on each (re)connect. Declarations are
 * idempotent; changing the arguments of an existing queue makes the broker
 * reject the declaration, so the queue must then be deleted first.
 *
 * exchange `exports` (direct, durable)
 *   --[`export.requested`]--> queue `exports.jobs` (classic, durable)
 *
 * Phase 11 (retries and dead letters):
 *
 * exchange `exports.retry` (direct, durable)
 *   --[`retry.<delay>ms`]--> queue `exports.retry.<delay>ms` (quorum, durable)
 *        x-message-ttl = <delay>, no consumers; expired messages are
 *        dead-lettered (at-least-once) to `exports` / `export.requested`,
 *        i.e. back to `exports.jobs`.
 *
 * exchange `exports.dlx` (direct, durable)
 *   --[`export.dead`]--> queue `exports.dead` (classic, durable, no TTL,
 *        no dead-letter exchange: messages stay until an operator removes
 *        them).
 *
 * `exports.jobs` keeps its Phase 05 arguments (no dead-letter exchange):
 * the worker publishes dead letters itself, with publisher confirms. Retry
 * queues are declared only by the worker (they depend on its retry
 * settings, see {@link assertRetryTopology}); everything else by every
 * process.
 */
export const EXPORTS_EXCHANGE = 'exports';
export const EXPORT_REQUESTED_ROUTING_KEY = 'export.requested';
export const EXPORT_JOBS_QUEUE = 'exports.jobs';

export const EXPORTS_RETRY_EXCHANGE = 'exports.retry';
export const EXPORTS_DEAD_LETTER_EXCHANGE = 'exports.dlx';
export const EXPORT_DEAD_ROUTING_KEY = 'export.dead';
export const EXPORT_DEAD_LETTER_QUEUE = 'exports.dead';

/** Routing key of the retry queue with this delay. */
export function retryRoutingKey(delayMs: number): string {
  return `retry.${delayMs}ms`;
}

/**
 * Name of the retry queue with this delay. The delay is part of the name, so
 * a changed retry setting declares new queues instead of conflicting with
 * the arguments of existing ones.
 */
export function retryQueueName(delayMs: number): string {
  return `exports.retry.${delayMs}ms`;
}

/**
 * Arguments of a retry queue. Quorum queue, because its dead-lettering can be
 * at-least-once (the message is removed only after `exports.jobs` has
 * confirmed it), which requires the `reject-publish` overflow behavior. A
 * single queue-level TTL means messages expire in arrival order.
 */
export function retryQueueArguments(delayMs: number): Record<string, unknown> {
  return {
    'x-queue-type': 'quorum',
    'x-message-ttl': delayMs,
    'x-dead-letter-exchange': EXPORTS_EXCHANGE,
    'x-dead-letter-routing-key': EXPORT_REQUESTED_ROUTING_KEY,
    'x-dead-letter-strategy': 'at-least-once',
    'x-overflow': 'reject-publish',
  };
}

export async function assertTopology(channel: Channel): Promise<void> {
  await channel.assertExchange(EXPORTS_EXCHANGE, 'direct', {
    durable: true,
    autoDelete: false,
  });
  await channel.assertQueue(EXPORT_JOBS_QUEUE, {
    durable: true,
    exclusive: false,
    autoDelete: false,
    // Explicit, so the queue type never depends on the broker's default.
    arguments: { 'x-queue-type': 'classic' },
  });
  await channel.bindQueue(
    EXPORT_JOBS_QUEUE,
    EXPORTS_EXCHANGE,
    EXPORT_REQUESTED_ROUTING_KEY,
  );

  await channel.assertExchange(EXPORTS_DEAD_LETTER_EXCHANGE, 'direct', {
    durable: true,
    autoDelete: false,
  });
  await channel.assertQueue(EXPORT_DEAD_LETTER_QUEUE, {
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: { 'x-queue-type': 'classic' },
  });
  await channel.bindQueue(
    EXPORT_DEAD_LETTER_QUEUE,
    EXPORTS_DEAD_LETTER_EXCHANGE,
    EXPORT_DEAD_ROUTING_KEY,
  );
}

/** Declares the retry exchange and one retry queue per delay. */
export async function assertRetryTopology(
  channel: Channel,
  delaysMs: readonly number[],
): Promise<void> {
  await channel.assertExchange(EXPORTS_RETRY_EXCHANGE, 'direct', {
    durable: true,
    autoDelete: false,
  });
  for (const delayMs of delaysMs) {
    const queue = retryQueueName(delayMs);
    await channel.assertQueue(queue, {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: retryQueueArguments(delayMs),
    });
    await channel.bindQueue(
      queue,
      EXPORTS_RETRY_EXCHANGE,
      retryRoutingKey(delayMs),
    );
  }
}
