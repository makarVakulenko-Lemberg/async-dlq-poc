import http from 'node:http';
import amqp from 'amqplib';
import { openChannel, RABBIT_URL } from './rabbit.js';
import { publishOrder } from './order-service.js';
import { startBilling } from './billing-service.js';
import { DLQ, MAX_ATTEMPTS, QUEUE, RETRY_QUEUE } from './topology.js';

const PORT = Number(process.env.PORT ?? 3000);

const clients = new Set();
const history = [];
let seq = 0;
let connected = false;
let connectionError = 'Connecting to RabbitMQ…';
let publishChannel;
let connectionAttempt = 0;

const server = http.createServer((req, res) => {
  handle(req, res).catch((error) => {
    const message = error instanceof Error ? error.message : String(error);
    if (res.headersSent) return;
    sendJson(res, error.statusCode ?? 500, { error: message });
  });
});

server.listen(PORT, () => {
  console.log(`API at http://localhost:${PORT}`);
});

connectServices();

async function connectServices() {
  const token = ++connectionAttempt;

  for (;;) {
    if (token !== connectionAttempt) return;
    let connection;
    try {
      connection = await amqp.connect(RABBIT_URL);
      connection.on('error', (error) => {
        console.error(`[ui] broker error: ${describeError(error)}`);
      });
      connection.on('close', () => {
        if (token !== connectionAttempt) return;
        connectionAttempt += 1;
        connected = false;
        publishChannel = undefined;
        connectionError = 'RabbitMQ connection closed. Reconnecting…';
        console.error('[ui] broker connection closed, retrying');
        setTimeout(() => connectServices(), 1000);
      });

      publishChannel = await openChannel(connection);
      publishChannel.on('error', (error) => {
        console.error(`[ui] publish channel: ${describeError(error)}`);
      });
      const billingChannel = await openChannel(connection);
      billingChannel.on('error', (error) => {
        console.error(`[ui] billing channel: ${describeError(error)}`);
      });
      await startBilling(billingChannel, {
        onCharged(order, attempt) {
          record({ type: 'charged', order, attempt });
        },
        onRetry(order, attempt, reason) {
          record({ type: 'retry', order, attempt, reason });
        },
        onDead(order, attempt, reason) {
          record({ type: 'dead', order, attempt, reason });
        },
      });

      if (token !== connectionAttempt) return;
      connected = true;
      connectionError = null;
      console.log('[ui] order-service and billing-service are attached to RabbitMQ');
      return;
    } catch (error) {
      if (token !== connectionAttempt) return;
      connected = false;
      publishChannel = undefined;
      connectionError = describeError(error);
      console.error(`[ui] waiting for RabbitMQ: ${connectionError}`);
      if (connection) {
        try { await connection.close(); } catch { /* already closed */ }
      }
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
  }
}

async function handle(req, res) {
  const url = new URL(req.url ?? '/', `http://${req.headers.host}`);

  if (req.method === 'GET' && url.pathname === '/api/events') {
    streamEvents(req, res);
    return;
  }

  if (req.method === 'GET' && url.pathname === '/api/state') {
    const [queues, dlq] = await Promise.all([queueStats(), peekDlq()]);
    sendJson(res, 200, {
      connected,
      error: connectionError,
      maxAttempts: MAX_ATTEMPTS,
      queues,
      dlq,
    });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/demo') {
    await requireBroker();
    const stamp = Date.now().toString(36);
    const orders = [
      { orderId: `A-${stamp}`, sku: 'book', amount: 42 },
      { orderId: `B-${stamp}`, sku: 'POISON', amount: 10 },
      { orderId: `C-${stamp}`, sku: 'lamp', amount: 18 },
    ];
    for (const order of orders) await sendOrder(order);
    sendJson(res, 202, { orders });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/orders') {
    await requireBroker();
    const body = await readBody(req);
    const order = normalizeOrder(body);
    await sendOrder(order);
    sendJson(res, 202, { order });
    return;
  }

  sendJson(res, 404, { error: 'Not found' });
}

async function sendOrder(order) {
  await publishOrder(publishChannel, order);
  record({ type: 'published', order });
}

function normalizeOrder(body) {
  const fail = Boolean(body.fail) || String(body.sku ?? '').toUpperCase() === 'POISON';
  const amount = Number(body.amount);
  const sku = fail ? 'POISON' : String(body.sku ?? 'book').trim().slice(0, 40) || 'book';
  return {
    orderId: `ord-${Date.now().toString(36)}`,
    sku,
    amount: Number.isFinite(amount) && amount > 0 ? amount : 1,
  };
}

function requireBroker() {
  if (!connected || !publishChannel) {
    const error = new Error(connectionError || 'RabbitMQ is not connected');
    error.statusCode = 503;
    throw error;
  }
}

function record(event) {
  const entry = { id: ++seq, ts: Date.now(), ...event };
  history.unshift(entry);
  if (history.length > 80) history.pop();
  const payload = `id: ${entry.id}\ndata: ${JSON.stringify(entry)}\n\n`;
  for (const client of clients) client.write(payload);
  return entry;
}

function streamEvents(req, res) {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    Connection: 'keep-alive',
  });
  res.write(':\n\n');
  for (const entry of history.slice().reverse()) {
    res.write(`id: ${entry.id}\ndata: ${JSON.stringify(entry)}\n\n`);
  }
  clients.add(res);
  req.on('close', () => clients.delete(res));
}

async function queueStats() {
  return Promise.all([QUEUE, RETRY_QUEUE, DLQ].map((name) => oneQueue(name)));
}

async function oneQueue(name) {
  try {
    const body = await rabbitApi(`/api/queues/%2F/${encodeURIComponent(name)}`);
    return {
      name,
      messages: body.messages ?? 0,
      ready: body.messages_ready ?? 0,
      unacked: body.messages_unacknowledged ?? 0,
      consumers: body.consumers ?? 0,
    };
  } catch {
    return { name, messages: null, ready: null, unacked: null, consumers: null };
  }
}

async function peekDlq() {
  try {
    const rows = await rabbitApi(`/api/queues/%2F/${encodeURIComponent(DLQ)}/get`, {
      method: 'POST',
      body: { count: 20, ackmode: 'ack_requeue_true', encoding: 'auto', truncate: 5000 },
    });
    if (!Array.isArray(rows)) return [];
    return rows.map((row) => {
      const headers = row.properties?.headers ?? {};
      let order = { orderId: '?', sku: '', amount: null };
      try {
        order = JSON.parse(row.payload);
      } catch {
        order = { orderId: row.properties?.message_id ?? '?', sku: '', amount: null };
      }
      return {
        orderId: order.orderId,
        sku: order.sku,
        amount: order.amount,
        error: headers['x-error'] ?? 'rejected',
        attempts: headers['x-attempts'] ?? MAX_ATTEMPTS,
      };
    });
  } catch {
    return [];
  }
}

async function rabbitApi(pathname, options = {}) {
  const rabbit = new URL(RABBIT_URL);
  const port = process.env.RABBIT_MGMT_PORT ?? '15672';
  const auth = Buffer.from(`${decodeURIComponent(rabbit.username)}:${decodeURIComponent(rabbit.password)}`).toString('base64');
  const response = await fetch(`http://${rabbit.hostname}:${port}${pathname}`, {
    method: options.method ?? 'GET',
    headers: {
      Authorization: `Basic ${auth}`,
      'Content-Type': 'application/json',
    },
    body: options.body ? JSON.stringify(options.body) : undefined,
  });
  if (!response.ok) {
    throw new Error(`${response.status} ${pathname}`);
  }
  return response.json();
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on('data', (chunk) => chunks.push(chunk));
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString();
      if (!raw) {
        resolve({});
        return;
      }
      try {
        resolve(JSON.parse(raw));
      } catch {
        reject(new Error('Expected JSON'));
      }
    });
  });
}

function describeError(error) {
  const text = rawError(error);
  if (text.includes('ECONNREFUSED')) return 'RabbitMQ is not accepting connections on port 5672';
  if (text.includes('Unexpected close') || text.includes('Socket closed')) return 'RabbitMQ connection dropped';
  return text;
}

function rawError(error) {
  if (error instanceof AggregateError) {
    const parts = error.errors.map((item) => item.code || item.message).filter(Boolean);
    if (parts.length) return parts.join(', ');
  }
  if (error instanceof Error) return error.message || error.code || error.name;
  return String(error);
}

function sendJson(res, status, body) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(body));
}
