const nf = new Intl.NumberFormat();

export const fmt = n => (n == null || Number.isNaN(n) ? '—' : nf.format(n));

export function fmtRate(n) {
  if (n == null) return '—';
  if (n >= 100) return nf.format(Math.round(n));
  return String(Number(n.toFixed(n >= 10 ? 1 : 2)));
}

export function fmtBytes(b) {
  if (b == null || b < 0) return '—';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let i = 0;
  while (b >= 1024 && i < units.length - 1) { b /= 1024; i++; }
  return (i === 0 ? b : b.toFixed(1)) + ' ' + units[i];
}

export function ago(ms) {
  if (ms == null || ms < 0) return '—';
  if (ms < 1000) return 'just now';
  const s = Math.round(ms / 1000);
  if (s < 60) return `${s}s ago`;
  const m = Math.round(s / 60);
  return m < 60 ? `${m}m ago` : `${Math.round(m / 60)}h ago`;
}

export function duration(ms) {
  const s = Math.floor(ms / 1000);
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  return h ? `${h}h ${m}m` : m ? `${m}m ${s % 60}s` : `${s}s`;
}

export const clock = ts => new Date(ts).toLocaleTimeString([], { hour12: false });

/** Pretty-prints JSON values; leaves anything else as is. */
export function prettyValue(v) {
  const s = String(v ?? '');
  if (/^\s*[{[]/.test(s)) {
    try { return JSON.stringify(JSON.parse(s), null, 2); } catch { /* not JSON */ }
  }
  return s;
}
