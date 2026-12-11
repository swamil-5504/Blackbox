import { fmt, fmtBytes } from '../format.js';
import { StatusTag } from './Status.jsx';

function Replicas({ partition, leaderStatus }) {
  return partition.replicas.map(id => {
    const inSync = partition.isr.includes(id);
    const kind = id === partition.leader ? 'leader' : inSync ? 'insync' : 'out';
    const follower = leaderStatus?.followers?.find(f => f.brokerId === id);
    const title = kind === 'leader'
      ? 'Leader'
      : inSync ? `In sync${follower ? `, lag ${follower.lag}` : ''}` : 'Out of the ISR';
    return (
      <span key={id} className={`replica ${kind}`} title={title}>
        {id}{kind === 'out' ? ' · out' : ''}
      </span>
    );
  });
}

function Health({ partition }) {
  if (!partition.leader) return <StatusTag level="critical">Offline</StatusTag>;
  if (partition.underReplicated) return <StatusTag level="warning">Under-replicated</StatusTag>;
  return <StatusTag level="good">Healthy</StatusTag>;
}

/** One row per partition of the given topics, with offsets from the leader's report. */
export default function PartitionTable({ topics, leaders }) {
  return (
    <div className="table-scroll">
      <table>
        <thead>
          <tr>
            <th>Topic</th><th className="num">Partition</th><th>Health</th><th>Leader</th>
            <th className="num">Epoch</th><th>Replicas (leader · in sync · out)</th>
            <th className="num">Log start</th><th className="num">High watermark</th><th className="num">Log end</th>
            <th className="num">Max follower lag</th><th className="num">Size</th><th className="num">Segments</th>
          </tr>
        </thead>
        <tbody>
          {topics.flatMap(t => t.partitions.map(p => {
            const rep = leaders.get(`${t.topic}/${p.partition}`);
            const lag = rep?.followers?.length ? Math.max(...rep.followers.map(f => Math.max(0, f.lag))) : 0;
            return (
              <tr key={`${t.topic}/${p.partition}`}>
                <td className="mono">{t.topic}</td>
                <td className="num">{p.partition}</td>
                <td><Health partition={p} /></td>
                <td className="mono">{p.leader || '—'}</td>
                <td className="num">{p.leaderEpoch}</td>
                <td><Replicas partition={p} leaderStatus={rep} /></td>
                <td className="num">{rep ? fmt(rep.logStartOffset) : '—'}</td>
                <td className="num">{rep ? fmt(rep.highWatermark) : '—'}</td>
                <td className="num">{rep ? fmt(rep.logEndOffset) : '—'}</td>
                <td className="num">
                  {rep ? fmt(lag) : '—'}
                  {lag > 0 && <span className="lag-bar" style={{ width: Math.min(60, 6 + Math.log10(lag + 1) * 18) }} />}
                </td>
                <td className="num">{rep ? fmtBytes(rep.sizeBytes) : '—'}</td>
                <td className="num">{rep ? rep.segments : '—'}</td>
              </tr>
            );
          }))}
        </tbody>
      </table>
    </div>
  );
}
