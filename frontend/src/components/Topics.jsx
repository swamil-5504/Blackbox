import { useState } from 'react';
import { api, enc } from '../api.js';
import { fmt, fmtBytes } from '../format.js';
import PartitionTable from './PartitionTable.jsx';
import { Empty } from './Status.jsx';

function CreateTopic({ onCreated }) {
  const [form, setForm] = useState({ name: '', partitions: 3, replicationFactor: '' });
  const [msg, setMsg] = useState(null);
  const [busy, setBusy] = useState(false);
  const set = key => e => setForm(f => ({ ...f, [key]: e.target.value }));

  async function submit(e) {
    e.preventDefault();
    const body = { name: form.name.trim(), partitions: Number(form.partitions) };
    if (form.replicationFactor) body.replicationFactor = Number(form.replicationFactor);
    setBusy(true);
    setMsg({ text: 'Creating…' });
    try {
      const t = await api('/api/topics', { method: 'POST', body, timeout: 15000 });
      setMsg({ ok: true, text: `Created ${t.topic}: ${t.partitionCount} partitions, replication factor ${t.replicationFactor}` });
      setForm(f => ({ ...f, name: '' }));
      onCreated();
    } catch (err) {
      setMsg({ ok: false, text: err.message });
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="panel">
      <div className="panel-head"><h2>Create topic</h2></div>
      <form className="form-row" onSubmit={submit}>
        <label>Name
          <input value={form.name} onChange={set('name')} required pattern="[A-Za-z0-9._\-]+" placeholder="orders" />
        </label>
        <label>Partitions
          <input type="number" min="1" max="1000" value={form.partitions} onChange={set('partitions')} />
        </label>
        <label>Replication factor
          <input type="number" min="1" value={form.replicationFactor} onChange={set('replicationFactor')} placeholder="default" />
        </label>
        <button className="btn primary" type="submit" disabled={busy}>Create</button>
        {msg && <span className={`form-msg ${msg.ok === true ? 'ok' : msg.ok === false ? 'err' : ''}`} role="status">{msg.text}</span>}
      </form>
    </div>
  );
}

function TopicCard({ topic, leaders, onBrowse, onDeleted, toast }) {
  const [deleting, setDeleting] = useState(false);
  let records = 0;
  let bytes = 0;
  for (const p of topic.partitions) {
    const rep = leaders.get(`${topic.topic}/${p.partition}`);
    if (rep) {
      records += rep.highWatermark - rep.logStartOffset;
      bytes += rep.sizeBytes;
    }
  }

  async function remove() {
    if (!confirm(`Delete topic "${topic.topic}" and all its records on every broker?`)) return;
    setDeleting(true);
    try {
      await api(`/api/topics/${enc(topic.topic)}`, { method: 'DELETE', timeout: 15000 });
      toast(`Deleted ${topic.topic}`);
      onDeleted();
    } catch (err) {
      toast(err.message);
      setDeleting(false);
    }
  }

  return (
    <div className="panel topic-card">
      <div className="panel-head">
        <h2>{topic.topic}</h2>
        <div className="form-row tight" style={{ margin: 0 }}>
          <button className="btn" onClick={() => onBrowse(topic.topic)}>Browse</button>
          <button className="btn danger" onClick={remove} disabled={deleting}>Delete</button>
        </div>
      </div>
      <div className="topic-meta">
        <span>{topic.partitionCount} partitions</span>
        <span>replication factor {topic.replicationFactor}</span>
        <span>{fmt(records)} committed records</span>
        <span>{fmtBytes(bytes)} on leaders</span>
      </div>
      <div style={{ marginTop: 10 }}>
        <PartitionTable topics={[topic]} leaders={leaders} />
      </div>
    </div>
  );
}

export default function Topics({ data, onBrowse, toast }) {
  return (
    <>
      <CreateTopic onCreated={data.refresh} />
      {data.topics.length
        ? data.topics.map(t => (
          <TopicCard key={t.topic} topic={t} leaders={data.leaders} onBrowse={onBrowse}
            onDeleted={data.refresh} toast={toast} />
        ))
        : <Empty>No topics yet.</Empty>}
    </>
  );
}
