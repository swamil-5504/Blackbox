import { useEffect, useRef, useState } from 'react';
import { api, enc } from '../api.js';
import { fmt, prettyValue } from '../format.js';
import { Empty } from './Status.jsx';

function TopicSelect({ topics, value, onChange }) {
  return (
    <select value={value} onChange={e => onChange(e.target.value)} required>
      {!topics.length && <option value="">(no topics)</option>}
      {topics.map(t => <option key={t.topic} value={t.topic}>{t.topic}</option>)}
    </select>
  );
}

/** Keeps a topic selection valid as topics come and go. */
function useTopicChoice(topics, initial) {
  const [topic, setTopic] = useState(initial || '');
  useEffect(() => {
    if (initial) setTopic(initial);
  }, [initial]);
  useEffect(() => {
    if (topics.length && !topics.some(t => t.topic === topic)) setTopic(topics[0].topic);
  }, [topics, topic]);
  return [topic, setTopic];
}

function Produce({ topics }) {
  const [topic, setTopic] = useTopicChoice(topics);
  const [form, setForm] = useState({ key: '', partition: '', acks: 'all', count: 1, value: '' });
  const [status, setStatus] = useState(null);
  const [log, setLog] = useState([]);
  const [busy, setBusy] = useState(false);
  const set = key => e => setForm(f => ({ ...f, [key]: e.target.value }));

  async function submit(e) {
    e.preventDefault();
    if (!topic) return;
    const count = Math.max(1, Math.min(5000, Number(form.count) || 1));
    setBusy(true);
    setStatus({ text: count > 1 ? `Sending 0 / ${count}…` : 'Sending…' });
    let ok = 0;
    let failed = 0;
    let next = 0;
    const lines = [];
    const started = performance.now();

    const sendOne = async i => {
      const body = { value: count > 1 ? `${form.value} #${i}` : form.value, acks: form.acks };
      if (form.key) body.key = form.key;
      else if (count > 1) body.key = `key-${i}`;
      if (form.partition !== '') body.partition = Number(form.partition);
      try {
        const r = await api(`/api/topics/${enc(topic)}/messages`, { method: 'POST', body });
        ok++;
        if (lines.length < 200) {
          lines.push({ ok: true, text: `${topic}-${r.partition} @ offset ${r.offset < 0 ? '(acks=0, not reported)' : r.offset} · leader ${r.leader}` });
        }
      } catch (err) {
        failed++;
        if (lines.length < 200) lines.push({ ok: false, text: `#${i}: ${err.code || ''} ${err.message}` });
      }
      if (count > 1 && (ok + failed) % 25 === 0) setStatus({ text: `Sending ${ok + failed} / ${count}…` });
    };
    const worker = async () => { while (next < count) await sendOne(next++); };
    await Promise.all(Array.from({ length: Math.min(8, count) }, worker));

    const secs = (performance.now() - started) / 1000;
    setStatus({ ok: !failed, text: `${ok} sent${failed ? `, ${failed} failed` : ''} in ${secs.toFixed(2)} s` });
    setLog(prev => [...lines.reverse(), ...prev].slice(0, 300));
    setBusy(false);
  }

  return (
    <div className="panel">
      <div className="panel-head"><h2>Produce</h2></div>
      <form className="form-col" onSubmit={submit}>
        <label>Topic <TopicSelect topics={topics} value={topic} onChange={setTopic} /></label>
        <div className="form-row tight">
          <label>Key <input value={form.key} onChange={set('key')} placeholder="(none)" /></label>
          <label>Partition <input type="number" min="0" value={form.partition} onChange={set('partition')} placeholder="auto" /></label>
          <label>Acks
            <select value={form.acks} onChange={set('acks')}>
              <option value="all">all</option><option value="1">1</option><option value="0">0</option>
            </select>
          </label>
          <label>Count <input type="number" min="1" max="5000" value={form.count} onChange={set('count')} /></label>
        </div>
        <label>Value
          <textarea rows="3" required value={form.value} onChange={set('value')}
            placeholder='{"orderId": 42, "status": "created"}' />
        </label>
        <p className="hint">
          With a count above 1, each value gets <code>#n</code> appended and, without a key, the key <code>key-n</code>.
        </p>
        <div className="form-row tight">
          <button className="btn primary" type="submit" disabled={busy || !topic}>Send</button>
          {status && <span className={`form-msg ${status.ok === true ? 'ok' : status.ok === false ? 'err' : ''}`} role="status">{status.text}</span>}
        </div>
      </form>
      {log.length > 0 && (
        <div className="produce-log">
          {log.map((l, i) => <div key={i} className={l.ok ? '' : 'err'}>{l.text}</div>)}
        </div>
      )}
    </div>
  );
}

function Browse({ topics, initialTopic }) {
  const [topic, setTopic] = useTopicChoice(topics, initialTopic);
  const [form, setForm] = useState({ partition: 0, offset: 0, limit: 50 });
  const [result, setResult] = useState(null);
  const [error, setError] = useState(null);
  const [loading, setLoading] = useState(false);
  const set = key => e => setForm(f => ({ ...f, [key]: e.target.value }));

  async function fetchPage(offset) {
    if (!topic) return;
    setLoading(true);
    try {
      const r = await api(`/api/topics/${enc(topic)}/partitions/${Number(form.partition)}/messages?offset=${offset}&limit=${Number(form.limit)}`);
      setResult({ ...r, from: offset });
      setError(null);
      setForm(f => ({ ...f, offset }));
    } catch (err) {
      setResult(null);
      setError(`${err.code || 'Error'}: ${err.message}`);
    } finally {
      setLoading(false);
    }
  }

  // Coming from a topic card's Browse button: show its first records once.
  const autoLoaded = useRef(null);
  useEffect(() => {
    if (initialTopic && topic === initialTopic && autoLoaded.current !== initialTopic) {
      autoLoaded.current = initialTopic;
      fetchPage(0);
    }
  });

  return (
    <div className="panel">
      <div className="panel-head"><h2>Browse partition</h2></div>
      <form className="form-row" onSubmit={e => { e.preventDefault(); fetchPage(Number(form.offset)); }}>
        <label>Topic <TopicSelect topics={topics} value={topic} onChange={setTopic} /></label>
        <label>Partition <input type="number" min="0" value={form.partition} onChange={set('partition')} /></label>
        <label>Offset <input type="number" min="0" value={form.offset} onChange={set('offset')} /></label>
        <label>Limit <input type="number" min="1" max="1000" value={form.limit} onChange={set('limit')} /></label>
        <button className="btn primary" type="submit" disabled={loading || !topic}>Fetch</button>
      </form>
      {error && <Empty>{error}</Empty>}
      {result && (
        <>
          <div className="muted small" style={{ margin: '10px 0 6px' }}>
            {result.topic}-{result.partition} · log start {fmt(result.logStartOffset)} · high watermark {fmt(result.highWatermark)} · {result.messages.length} record(s) from offset {fmt(result.from)}
          </div>
          {result.messages.length ? (
            <div className="table-scroll">
              <table>
                <thead><tr><th className="num">Offset</th><th>Key</th><th>Value</th><th>Timestamp</th></tr></thead>
                <tbody>
                  {result.messages.map(m => (
                    <tr key={m.offset}>
                      <td className="num">{m.offset}</td>
                      <td className="mono">{m.key == null ? <span className="muted">null</span> : m.key}</td>
                      <td className="value-cell">{prettyValue(m.value)}</td>
                      <td className="mono muted">{new Date(m.timestamp).toLocaleString()}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : <Empty>No committed records at this offset.</Empty>}
          {result.messages.length > 0 && result.nextOffset < result.highWatermark && (
            <div className="form-row tight">
              <button className="btn" onClick={() => fetchPage(result.nextOffset)} disabled={loading}>Next page</button>
            </div>
          )}
        </>
      )}
    </div>
  );
}

export default function Messages({ data, browseTopic }) {
  return (
    <div className="grid-2">
      <Produce topics={data.topics} />
      <Browse topics={data.topics} initialTopic={browseTopic} />
    </div>
  );
}
