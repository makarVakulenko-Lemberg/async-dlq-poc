import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { connectRabbit, openChannel, publish } from './rabbit.js';
import {
  assertTopology,
  deliveryAttempt,
  DLQ,
  DLX,
  MAX_ATTEMPTS,
  QUEUE,
} from './topology.js';

const chargedOrderIds = new Set();

export async function charge(order) {
  await new Promise((resolve) => setTimeout(resolve, 20));
  if (order.sku === 'POISON') {
    throw new Error('payment provider rejected the charge');
  }
}

export async function startBilling(channel, hooks = {}) {
  await assertTopology(channel);

  await channel.consume(QUEUE, (message) => {
    if (!message) return;
    handleDelivery(channel, message, hooks).catch((error) => {
      console.error('[billing-service] handler error', error);
    });
  });

  console.log('[billing-service] waiting for orders');
}

async function handleDelivery(channel, message, hooks) {
  const order = JSON.parse(message.content.toString());
  const attempt = deliveryAttempt(message);

  if (chargedOrderIds.has(order.orderId)) {
    channel.ack(message);
    console.log(`[billing-service] duplicate ${order.orderId} ignored`);
    return;
  }

  try {
    await charge(order);
    chargedOrderIds.add(order.orderId);
    channel.ack(message);
    console.log(`[billing-service] charged ${order.orderId} on attempt ${attempt}`);
    hooks.onCharged?.(order, attempt);
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);

    if (attempt >= MAX_ATTEMPTS) {
      await publish(channel, DLX, '', message.content, {
        persistent: true,
        contentType: 'application/json',
        messageId: order.orderId,
        headers: {
          'x-error': reason,
          'x-attempts': attempt,
          'x-original-queue': QUEUE,
        },
      });
      channel.ack(message);
      console.log(`[billing-service] ${order.orderId} moved to ${DLQ} after ${attempt} attempts: ${reason}`);
      hooks.onDead?.(order, attempt, reason);
      return;
    }

    channel.nack(message, false, false);
    console.log(`[billing-service] ${order.orderId} failed attempt ${attempt}, retry in 1s: ${reason}`);
    hooks.onRetry?.(order, attempt, reason);
  }
}

async function main() {
  const connection = await connectRabbit();
  const channel = await openChannel(connection);
  await startBilling(channel);

  const shutdown = async () => {
    await channel.close();
    await connection.close();
    process.exit(0);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

if (isDirectRun(import.meta.url)) {
  main().catch((error) => {
    console.error(error.message);
    process.exit(1);
  });
}

function isDirectRun(metaUrl) {
  const entry = process.argv[1];
  if (!entry) return false;
  return path.resolve(fileURLToPath(metaUrl)) === path.resolve(entry);
}
