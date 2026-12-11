// Management API client. Calls go to the broker that served the page; if it
// stops answering, reads fail over to the other brokers' HTTP ports.

export class ApiError extends Error {
  constructor(body, status) {
    super(body?.message || `HTTP ${status}`);
    this.code = body?.errorCode;
    this.status = status;
  }
}

const conn = {
  base: '',            // '' = same origin (also works behind the Vite dev proxy)
  endpoints: [],
  onSwitch: null,
};

export function setEndpoints(endpoints) {
  conn.endpoints = endpoints;
}

export function onBrokerSwitch(callback) {
  conn.onSwitch = callback;
}

async function request(base, path, { method = 'GET', body, timeout = 8000 } = {}) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeout);
  try {
    const res = await fetch(base + path, {
      method,
      headers: body ? { 'Content-Type': 'application/json' } : undefined,
      body: body ? JSON.stringify(body) : undefined,
      signal: ctrl.signal,
    });
    const text = await res.text();
    const json = text ? JSON.parse(text) : null;
    if (!res.ok) throw new ApiError(json, res.status);
    return json;
  } finally {
    clearTimeout(timer);
  }
}

export async function api(path, options = {}) {
  const write = options.method && options.method !== 'GET';
  const candidates = [conn.base, ...conn.endpoints.filter(e => e !== conn.base)];
  let lastError;
  for (const base of candidates) {
    try {
      const result = await request(base, path, options);
      if (base !== conn.base) {
        conn.base = base;
        conn.onSwitch?.(base);
      }
      return result;
    } catch (e) {
      if (e instanceof ApiError) throw e; // the broker answered: no failover
      lastError = e.name === 'AbortError' ? new Error('Request timed out') : e;
      if (write) break; // never repeat a write on another broker
    }
  }
  throw lastError || new Error('No broker reachable');
}

export const enc = encodeURIComponent;
