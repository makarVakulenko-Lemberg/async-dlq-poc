export const EXCHANGE = 'orders';
export const RETRY_EXCHANGE = 'orders.retry';
export const DLX = 'orders.dlx';
export const ROUTING_KEY = 'billing';

export const QUEUE = 'billing.orders';
export const RETRY_QUEUE = 'billing.orders.retry';
export const DLQ = 'billing.orders.dlq';

export const MAX_ATTEMPTS = 3;
export const RETRY_DELAY_MS = 1000;

export async function assertTopology(channel) {
  await channel.assertExchange(EXCHANGE, 'direct', { durable: true });
  await channel.assertExchange(RETRY_EXCHANGE, 'direct', { durable: true });
  await channel.assertExchange(DLX, 'fanout', { durable: true });

  await channel.assertQueue(QUEUE, {
    durable: true,
    arguments: {
      'x-dead-letter-exchange': RETRY_EXCHANGE,
      'x-dead-letter-routing-key': ROUTING_KEY,
    },
  });

  await channel.assertQueue(RETRY_QUEUE, {
    durable: true,
    arguments: {
      'x-message-ttl': RETRY_DELAY_MS,
      'x-dead-letter-exchange': EXCHANGE,
      'x-dead-letter-routing-key': ROUTING_KEY,
    },
  });

  await channel.assertQueue(DLQ, { durable: true });

  await channel.bindQueue(QUEUE, EXCHANGE, ROUTING_KEY);
  await channel.bindQueue(RETRY_QUEUE, RETRY_EXCHANGE, ROUTING_KEY);
  await channel.bindQueue(DLQ, DLX, '');
}

export function deliveryAttempt(message) {
  const deaths = message.properties.headers?.['x-death'];
  if (!Array.isArray(deaths)) return 1;

  const rejected = deaths.find(
    (entry) => entry.queue === QUEUE && entry.reason === 'rejected',
  );
  return Number(rejected?.count ?? 0) + 1;
}
