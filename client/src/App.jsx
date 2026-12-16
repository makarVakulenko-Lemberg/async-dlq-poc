import { useEffect, useRef, useState } from 'react';
import { fetchState, publishDemo, publishOrder } from './api.js';

const QUEUE_LABELS = {
  'billing.orders': 'Main queue',
  'billing.orders.retry': 'Retry hold',
  'billing.orders.dlq': 'Dead letter',
};

const FLOW = ['order-service', 'billing.orders', 'billing-service', 'retry', 'DLQ'];

export default function App() {
  const [status, setStatus] = useState({ connected: false, text: 'Connecting…' });
  const [events, setEvents] = useState([]);
  const [queues, setQueues] = useState([]);
  const [dlq, setDlq] = useState([]);
  const [busy, setBusy] = useState(false);
  const [sku, setSku] = useState('pen');
  const [amount, setAmount] = useState('15');
  const [fail, setFail] = useState(false);
  const seen = useRef(new Set());

  useEffect(() => {
    const source = new EventSource('/api/events');
    source.onmessage = (message) => {
      const event = JSON.parse(message.data);
      if (seen.current.has(event.id)) return;
      seen.current.add(event.id);
      setEvents((current) => [event, ...current].slice(0, 80));
    };
    return () => source.close();
  }, []);

  useEffect(() => {
    let cancelled = false;

    async function refresh() {
      try {
        const state = await fetchState();
        if (cancelled) return;
        setStatus({
          connected: state.connected,
          text: state.connected ? 'RabbitMQ connected' : (state.error || 'Waiting for RabbitMQ'),
        });
        if (state.connected) {
          setQueues(state.queues ?? []);
          setDlq(state.dlq ?? []);
        }
      } catch {
        if (!cancelled) setStatus({ connected: false, text: 'UI lost the API' });
      }
    }

    refresh();
    const timer = setInterval(refresh, 1000);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, []);

  async function run(action) {
    setBusy(true);
    try {
      await action();
    } catch (error) {
      setStatus({ connected: false, text: error.message });
    } finally {
      setBusy(false);
    }
  }

  const disabled = busy || !status.connected;

  return (
    <main>
      <header>
        <div>
          <h1>Orders, billing, dead letters</h1>
          <p className="lede">
            order-service publishes through RabbitMQ. billing-service charges the order, retries twice, then parks a poison message in the DLQ.
          </p>
        </div>
        <div className={status.connected ? 'status ok' : 'status bad'}>{status.text}</div>
      </header>

      <div className="flow" aria-hidden="true">
        {FLOW.map((step, index) => (
          <span key={step}>
            {index > 0 && <i />}
            <b className={step === 'DLQ' ? 'dead' : ''}>{step}</b>
          </span>
        ))}
      </div>

      <section className="panel actions">
        <div className="runbox">
          <button className="primary" type="button" disabled={disabled} onClick={() => run(publishDemo)}>
            Run sample
          </button>
          <span className="hint">One book, one failing order, one lamp.</span>
        </div>
        <form
          onSubmit={(event) => {
            event.preventDefault();
            run(() => publishOrder({ sku, amount: Number(amount), fail }));
          }}
        >
          <label>
            SKU
            <input value={sku} onChange={(event) => setSku(event.target.value)} required />
          </label>
          <label>
            Amount
            <input
              type="number"
              min="1"
              value={amount}
              onChange={(event) => setAmount(event.target.value)}
              required
            />
          </label>
          <label className="check">
            <input type="checkbox" checked={fail} onChange={(event) => setFail(event.target.checked)} />
            Fail this charge
          </label>
          <button className="secondary" type="submit" disabled={disabled}>Publish</button>
        </form>
      </section>

      <section className="queues">
        {queues.map((queue) => (
          <QueueCard key={queue.name} queue={queue} />
        ))}
      </section>

      <section className="columns">
        <div className="panel">
          <h2>Activity</h2>
          {events.length === 0 ? (
            <p className="empty">Nothing yet. Run the sample.</p>
          ) : (
            <ol>
              {events.map((event) => (
                <li key={event.id} className={`event ${event.type}`}>
                  <b>{event.order.orderId}</b> {describe(event)}
                  <span className="meta">
                    {new Date(event.ts).toLocaleTimeString()} · {event.order.sku} · {event.order.amount}
                  </span>
                </li>
              ))}
            </ol>
          )}
        </div>
        <div className="panel">
          <h2>Dead-letter queue</h2>
          {dlq.length === 0 ? (
            <p className="empty">Empty. A failing order lands here after 3 attempts.</p>
          ) : (
            <ul>
              {dlq.map((row) => (
                <li key={row.orderId} className="parked">
                  <b>{row.orderId}</b> parked
                  <span className="meta">{row.attempts} attempts · {row.error}</span>
                </li>
              ))}
            </ul>
          )}
        </div>
      </section>
    </main>
  );
}

function QueueCard({ queue }) {
  const kind = queue.name.endsWith('.dlq') ? 'dlq' : queue.name.endsWith('.retry') ? 'retry' : '';
  const consumers = queue.consumers == null
    ? ''
    : `${queue.consumers} consumer${queue.consumers === 1 ? '' : 's'}`;
  const caption = [QUEUE_LABELS[queue.name], consumers].filter(Boolean).join(' · ');

  return (
    <article className={`panel queue ${kind}`}>
      <span className="name">{queue.name}</span>
      <strong>{queue.messages == null ? '—' : queue.messages}</strong>
      <small>{caption}</small>
    </article>
  );
}

function describe(event) {
  if (event.type === 'published') return 'published by order-service';
  if (event.type === 'charged') return `charged on attempt ${event.attempt}`;
  if (event.type === 'retry') return `failed attempt ${event.attempt} of 3, retry in 1s`;
  return `moved to the DLQ after ${event.attempt} attempts`;
}
