import amqp from 'amqplib';

export const RABBIT_URL = process.env.RABBIT_URL ?? 'amqp://app:app@localhost:5672';

export async function connectRabbit() {
  let lastError;

  for (let attempt = 1; attempt <= 30; attempt += 1) {
    try {
      return await amqp.connect(RABBIT_URL);
    } catch (error) {
      lastError = error;
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
  }

  const detail = lastError instanceof Error ? lastError.message : String(lastError);
  throw new Error(
    `Could not connect to RabbitMQ at ${RABBIT_URL}. Start it with: docker compose up -d. ${detail}`,
  );
}

export async function openChannel(connection) {
  const channel = await connection.createConfirmChannel();
  await channel.prefetch(1);
  return channel;
}

export function publish(channel, exchange, routingKey, body, options) {
  return new Promise((resolve, reject) => {
    channel.publish(exchange, routingKey, body, options, (error) => {
      if (error) reject(error);
      else resolve();
    });
  });
}
