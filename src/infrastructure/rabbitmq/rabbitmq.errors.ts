/**
 * A message was not confirmed as stored by the broker: there is no
 * connection, the broker rejected or could not route it, the channel closed,
 * or the confirmation did not arrive in time. In the last two cases the
 * message may still have been delivered.
 */
export class RabbitMqPublishError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = 'RabbitMqPublishError';
  }
}
