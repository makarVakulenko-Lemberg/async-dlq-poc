import { connectRabbit, openChannel } from './rabbit.js';
import { DLQ } from './topology.js';
import { publishOrder, sampleOrders } from './order-service.js';
import { startBilling } from './billing-service.js';

const connection = await connectRabbit();
const channel = await openChannel(connection);

const charged = [];
const dead = [];

await startBilling(channel, {
  onCharged(order) {
    charged.push(order.orderId);
  },
  onDead(order) {
    dead.push(order.orderId);
  },
});

for (const order of sampleOrders) {
  await publishOrder(channel, order);
}

const finished = await waitFor(
  () => charged.includes('1001') && charged.includes('1003') && dead.includes('1002'),
  20000,
);

const parked = await readOne(channel, DLQ);
if (parked) {
  const headers = parked.properties.headers ?? {};
  console.log(
    `[dlq] ${JSON.parse(parked.content.toString()).orderId} parked: ${headers['x-error']} (attempts=${headers['x-attempts']})`,
  );
  channel.ack(parked);
} else {
  console.log('[dlq] empty');
}

console.log(`charged: ${charged.join(', ') || 'none'}`);
console.log(`dead-lettered: ${dead.join(', ') || 'none'}`);

await channel.close();
await connection.close();

if (!finished || !parked) {
  process.exit(1);
}

function waitFor(predicate, timeoutMs) {
  const started = Date.now();
  return new Promise((resolve) => {
    const timer = setInterval(() => {
      if (predicate()) {
        clearInterval(timer);
        resolve(true);
      } else if (Date.now() - started >= timeoutMs) {
        clearInterval(timer);
        resolve(false);
      }
    }, 100);
  });
}

async function readOne(channel, queue) {
  for (let i = 0; i < 20; i += 1) {
    const message = await channel.get(queue, { noAck: false });
    if (message) return message;
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
  return null;
}
