import { ago, clock, fmt } from '../format.js';
import { Empty } from './Status.jsx';

function Group({ group, topics, leaders }) {
  const owners = {};
  for (const [topic, byConsumer] of Object.entries(group.assignments || {})) {
    for (const [consumer, partitions] of Object.entries(byConsumer)) {
      for (const p of partitions) owners[`${topic}/${p}`] = consumer;
    }
  }
  const rows = [];
  for (const topic of group.topics || []) {
    const meta = topics.find(t => t.topic === topic);
    for (const p of meta?.partitions || []) {
      const committed = group.committedOffsets?.[topic]?.[p.partition];
      const hw = leaders.get(`${topic}/${p.partition}`)?.highWatermark;
      rows.push({ topic, partition: p.partition, owner: owners[`${topic}/${p.partition}`], committed, hw,
        lag: hw != null ? hw - (committed ?? 0) : null });
    }
  }
  const now = Date.now();

  return (
    <div className="panel">
      <div className="panel-head">
        <h2 className="mono">{group.groupId}</h2>
        <span className="muted small">
          coordinator {group.coordinator} · generation {group.generation} · session timeout {group.sessionTimeoutMs / 1000}s
        </span>
      </div>
      <div className="group-members">
        {group.members?.length
          ? group.members.map(m => (
            <span key={m.consumerId} className="badge" title={`joined ${new Date(m.joinedAt).toLocaleTimeString()}`}>
              {m.consumerId} · heartbeat {ago(now - m.lastHeartbeat)}
            </span>
          ))
          : <span className="muted small">No active members</span>}
      </div>
      {rows.length ? (
        <div className="table-scroll">
          <table>
            <thead>
              <tr><th>Topic</th><th className="num">Partition</th><th>Owner</th>
                <th className="num">Committed offset</th><th className="num">High watermark</th><th className="num">Lag</th></tr>
            </thead>
            <tbody>
              {rows.map(r => (
                <tr key={`${r.topic}/${r.partition}`}>
                  <td className="mono">{r.topic}</td>
                  <td className="num">{r.partition}</td>
                  <td className="mono">{r.owner || '—'}</td>
                  <td className="num">{r.committed == null ? <span className="muted">none</span> : fmt(r.committed)}</td>
                  <td className="num">{fmt(r.hw)}</td>
                  <td className="num">{fmt(r.lag)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : <div className="muted small">Not subscribed to any topic.</div>}
      {group.rebalances?.length > 0 && (
        <div style={{ marginTop: 10 }}>
          <div className="muted small" style={{ marginBottom: 4 }}>Recent rebalances</div>
          {group.rebalances.slice(-5).reverse().map(r => (
            <div key={r.generation} className="small">
              <span className="mono muted">{clock(r.timestamp)}</span> generation {r.generation}: {r.reason}
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

export default function Groups({ data }) {
  const groups = data.reports.flatMap(r => r.groups || []);
  if (!groups.length) {
    return (
      <Empty>
        No consumer groups yet. Groups are created by consumers over the TCP API, for example<br /><br />
        <code>{'{"command":"CREATE_GROUP","groupId":"billing"}'}</code> then <code>SUBSCRIBE</code> and <code>JOIN_GROUP</code>.
      </Empty>
    );
  }
  return groups.map(g => (
    <Group key={`${g.coordinator}/${g.groupId}`} group={g} topics={data.topics} leaders={data.leaders} />
  ));
}
