# Async messaging POC (RabbitMQ + DLQ)

Короткий Node.js POC під завдання: надійна асинхронна комунікація між мікросервісами через брокер повідомлень і обробка помилок через Dead Letter Queue.

Broker: **RabbitMQ**. Two services:

- `order-service` publishes `OrderCreated`
- `billing-service` consumes it and charges the order

Kafka and SQS are the same idea (retry, then park a poison message). RabbitMQ is the small local setup: the dead-letter exchange is a broker feature, so there is no cloud account and no cluster.

## What “reliable” means here

- Durable exchange and queues, persistent messages, publisher confirms. The broker has the message before the publisher moves on.
- Manual ack. If billing crashes before `ack`, RabbitMQ delivers the message again.
- Prefetch 1, so one billing instance does not hoard unacked work.
- A repeated `orderId` is ignored, so a redelivery does not charge twice.
- A failed charge is `nack`ed (no requeue). The queue’s dead-letter exchange holds it for 1 second, then sends it back.
- After 3 failed attempts the message is published to `billing.orders.dlq` and acked on the main queue, so it stops blocking the others.

`sku: "POISON"` always fails, which is how the demo fills the DLQ.

```
order-service --> orders --> billing.orders --> billing-service
                                 |  nack
                                 v
                          billing.orders.retry (1s)
                                 |
                                 v
                          billing.orders  (attempt 2, 3)
                                 |
                                 v
                          billing.orders.dlq
```

## Run

```bash
docker compose up -d
npm install
npm start
```

Open http://localhost:5173 and click **Run sample**. The React page talks to the API on port 3000. A book and a lamp are charged. The failing order is retried, then shows up in the dead-letter queue on the right.

RabbitMQ’s own UI is at http://localhost:15672 (`app` / `app`).

Do not start `npm run billing-service` while the page is open. The page is already the billing consumer, and a second one would split the messages.

On this PC the Docker engine is inside WSL and the Compose plugin is the older `docker-compose` command:

```bash
wsl -e docker-compose up -d
```

Run the services in two terminals if you want them as separate processes. Start billing first:

```bash
npm run billing-service
npm run order-service
```

`npm run demo` is the same flow without the page. It exits 0 only when orders `1001` and `1003` are charged and `1002` is sitting in the DLQ. Stop the page first, or that order will be consumed by the UI server.
