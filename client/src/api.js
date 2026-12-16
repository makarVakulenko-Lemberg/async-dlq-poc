export async function fetchState() {
  const response = await fetch('/api/state');
  if (!response.ok) throw new Error('Could not read broker state');
  return response.json();
}

export async function publishDemo() {
  return post('/api/demo', {});
}

export async function publishOrder(order) {
  return post('/api/orders', order);
}

async function post(url, body) {
  const response = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  const payload = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(payload.error || response.statusText);
  return payload;
}
