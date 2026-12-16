import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { connectRabbit, openChannel, publish } from './rabbit.js';
import { assertTopology, EXCHANGE, ROUTING_KEY } from './topology.js';

export const sampleOrders = [
  { orderId: '1001', sku: 'book', amount: 42 },
  { orderId: '1002', sku: 'POISON', amount: 10 },
  { orderId: '1003', sku: 'lamp', amount: 18 },
];

export function publishOrder(channel, order) {
  const body = Buffer.from(JSON.stringify(order));
  console.log(`[order-service] published ${order.orderId} (${order.sku})`);
  return publish(channel, EXCHANGE, ROUTING_KEY, body, {
    persistent: true,
    contentType: 'application/json',
    messageId: order.orderId,
    type: 'OrderCreated',
    appId: 'order-service',
  });
}

async function main() {
  const connection = await connectRabbit();
  const channel = await openChannel(connection);
  await assertTopology(channel);

  for (const order of sampleOrders) {
    await publishOrder(channel, order);
  }

  await channel.close();
  await connection.close();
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
