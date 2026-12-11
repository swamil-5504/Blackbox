import { useMemo, useState } from 'react';
import { clock } from '../format.js';
import { Empty, StatusTag } from './Status.jsx';

function Severity({ value }) {
  if (value === 'ERROR') return <StatusTag level="critical">Error</StatusTag>;
  if (value === 'WARN') return <StatusTag level="warning">Warning</StatusTag>;
  return <span className="status muted">Info</span>;
}

export default function Events({ data }) {
  const [severity, setSeverity] = useState('');
  const [category, setCategory] = useState('');
  const [broker, setBroker] = useState('');

  const events = useMemo(() => {
    const seen = new Set();
    return data.reports
      .flatMap(r => r.events || [])
      .filter(e => {
        const key = `${e.brokerId}:${e.id}`;
        if (seen.has(key)) return false;
        seen.add(key);
        return true;
      })
      .sort((a, b) => b.timestamp - a.timestamp);
  }, [data.reports]);

  const categories = [...new Set(events.map(e => e.category))].sort();
  const brokers = [...new Set(events.map(e => e.brokerId))].sort();
  const shown = events.filter(e => (!severity || e.severity === severity)
    && (!category || e.category === category) && (!broker || e.brokerId === broker));

  return (
    <div className="panel">
      <div className="panel-head">
        <h2>Cluster events</h2>
        <div className="filters">
          <label>Severity
            <select value={severity} onChange={e => setSeverity(e.target.value)}>
              <option value="">All</option><option>INFO</option><option>WARN</option><option>ERROR</option>
            </select>
          </label>
          <label>Category
            <select value={category} onChange={e => setCategory(e.target.value)}>
              <option value="">All</option>{categories.map(c => <option key={c}>{c}</option>)}
            </select>
          </label>
          <label>Broker
            <select value={broker} onChange={e => setBroker(e.target.value)}>
              <option value="">All</option>{brokers.map(b => <option key={b}>{b}</option>)}
            </select>
          </label>
        </div>
      </div>
      <div className="events">
        {shown.length ? shown.slice(0, 500).map(e => (
          <div className="event" key={`${e.brokerId}:${e.id}`}>
            <span className="time">{clock(e.timestamp)}</span>
            <span><Severity value={e.severity} /></span>
            <span className="mono">{e.brokerId}</span>
            <span className="type">{e.type}</span>
            <span>{e.message}</span>
          </div>
        )) : <Empty>No events match.</Empty>}
      </div>
    </div>
  );
}
