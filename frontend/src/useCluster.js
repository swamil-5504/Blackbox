import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { api, setEndpoints } from './api.js';

const POLL_MS = 2000;

/** Polls the cluster views every two seconds and derives what the views share. */
export function useCluster() {
  const [data, setData] = useState({ cluster: null, status: null, topics: [] });
  const [connected, setConnected] = useState(false);
  const [error, setError] = useState(null);
  const [paused, setPaused] = useState(false);
  const inFlight = useRef(false);

  const refresh = useCallback(async () => {
    if (inFlight.current) return;
    inFlight.current = true;
    try {
      const [cluster, status, topics] = await Promise.all([
        api('/api/cluster'), api('/api/cluster/status'), api('/api/topics'),
      ]);
      setEndpoints(cluster.brokers
        .filter(b => b.httpPort > 0)
        .map(b => `${location.protocol}//${b.host}:${b.httpPort}`));
      setData({ cluster, status, topics });
      setConnected(true);
      setError(null);
    } catch (e) {
      setConnected(false);
      setError(e.message);
    } finally {
      inFlight.current = false;
    }
  }, []);

  useEffect(() => {
    if (paused) return undefined;
    refresh();
    const timer = setInterval(refresh, POLL_MS);
    return () => clearInterval(timer);
  }, [paused, refresh]);

  const derived = useMemo(() => derive(data), [data]);
  return { ...data, ...derived, connected, error, paused, setPaused, refresh };
}

function derive({ status }) {
  const reports = Object.values(status?.brokers || {});

  // Leader-side replica status, keyed by "topic/partition".
  const leaders = new Map();
  for (const r of reports) {
    for (const rep of r.replicas || []) {
      if (rep.role === 'LEADER') leaders.set(`${rep.topic}/${rep.partition}`, rep);
    }
  }

  // Cluster-wide records per second, summed over brokers.
  const sums = new Map();
  for (const r of reports) {
    for (const p of r.history || []) {
      const s = sums.get(p.timestamp) || { timestamp: p.timestamp, produced: 0, consumed: 0, replicated: 0 };
      s.produced += p.produced;
      s.consumed += p.consumed;
      s.replicated += p.replicated;
      sums.set(p.timestamp, s);
    }
  }
  const throughput = [...sums.values()].sort((a, b) => a.timestamp - b.timestamp);
  throughput.pop(); // the current second is still filling up

  return { reports, leaders, throughput: throughput.slice(-120) };
}

export function rate(points, key, seconds = 10) {
  const tail = points.slice(-seconds);
  return tail.length ? tail.reduce((a, p) => a + p[key], 0) / tail.length : 0;
}
