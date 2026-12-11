import { ago, duration, fmt, fmtRate } from '../format.js';
import { rate } from '../useCluster.js';
import PartitionTable from './PartitionTable.jsx';
import { BrokerStatus, Empty, StatusTag } from './Status.jsx';
import ThroughputChart from './ThroughputChart.jsx';

function Tile({ label, value, unit, sub }) {
  return (
    <div className="tile">
      <div className="label">{label}</div>
      <div className="value">{value}{unit && <small className="muted"> {unit}</small>}</div>
      <div className="sub">{sub}</div>
    </div>
  );
}

function Tiles({ cluster, topics, reports, throughput }) {
  const total = cluster.brokers.length;
  const alive = cluster.brokers.filter(b => b.status === 'ALIVE').length;
  const partitions = topics.reduce((a, t) => a + t.partitionCount, 0);
  const produced = reports.reduce((a, r) => a + (r.totals?.produced || 0), 0);
  const consumed = reports.reduce((a, r) => a + (r.totals?.consumed || 0), 0);
  return (
    <div className="tiles">
      <Tile label="Brokers alive" value={`${alive} / ${total}`}
        sub={alive === total
          ? <StatusTag level="good">All reachable</StatusTag>
          : <StatusTag level="critical">{total - alive} down</StatusTag>} />
      <Tile label="Controller" value={cluster.controller || 'none'}
        sub={cluster.hasQuorum
          ? <StatusTag level="good">Majority quorum</StatusTag>
          : <StatusTag level="critical">No quorum</StatusTag>} />
      <Tile label="Topics" value={fmt(cluster.topicCount)} sub={`${fmt(partitions)} partitions`} />
      <Tile label="Under-replicated partitions" value={fmt(cluster.underReplicatedPartitions)}
        sub={cluster.underReplicatedPartitions
          ? <StatusTag level="warning">ISR below replicas</StatusTag>
          : <StatusTag level="good">Fully replicated</StatusTag>} />
      <Tile label="Offline partitions" value={fmt(cluster.offlinePartitions)}
        sub={cluster.offlinePartitions
          ? <StatusTag level="critical">No leader</StatusTag>
          : <StatusTag level="good">All have a leader</StatusTag>} />
      <Tile label="Produce rate (10 s avg)" value={fmtRate(rate(throughput, 'produced'))} unit="/s"
        sub={`${fmt(produced)} since start`} />
      <Tile label="Consume rate (10 s avg)" value={fmtRate(rate(throughput, 'consumed'))} unit="/s"
        sub={`${fmt(consumed)} since start`} />
      <Tile label="Metadata version" value={fmt(cluster.metadataVersion)} sub={`served by ${cluster.servedBy}`} />
    </div>
  );
}

function Broker({ broker, report, cluster }) {
  const health = broker.health || {};
  const up = broker.status === 'ALIVE' && !report?.error;
  const self = broker.brokerId === cluster.servedBy;
  const replicas = report?.replicas || [];
  const show = v => (up ? v : '—');
  const error = report?.error || health.lastError;
  return (
    <div className={`broker ${up ? '' : 'down'}`}>
      <div className="broker-head">
        <span className="broker-id">{broker.brokerId}</span>
        <BrokerStatus status={report?.error ? 'UNAVAILABLE' : broker.status} />
        {broker.brokerId === cluster.controller && <span className="badge ctrl">Controller</span>}
        {self && <span className="badge">This page</span>}
        <span className="spacer" />
        <span className="muted small mono">{broker.host}:{broker.port} · http {broker.httpPort || 'off'}</span>
      </div>
      <div className="kv">
        <div><span>Leads</span><b>{show(replicas.filter(r => r.role === 'LEADER').length)}</b></div>
        <div><span>Follows</span><b>{show(replicas.filter(r => r.role === 'FOLLOWER').length)}</b></div>
        <div><span>Produced</span><b>{show(fmt(report?.totals?.produced))}</b></div>
        <div><span>Replicated</span><b>{show(fmt(report?.totals?.replicated))}</b></div>
        <div><span>Uptime</span><b>{up && report?.startedAt ? duration(report.timestamp - report.startedAt) : '—'}</b></div>
        <div><span>Heartbeat</span><b>{self ? 'local' : health.lastHeartbeat ? ago(Date.now() - health.lastHeartbeat) : '—'}</b></div>
        <div><span>Latency</span><b>{!self && up && health.lastLatencyMs != null ? `${health.lastLatencyMs} ms` : '—'}</b></div>
        <div><span>Metadata v</span><b>{show(fmt(report?.metadataVersion))}</b></div>
      </div>
      {!up && error && <div className="err">{error}</div>}
    </div>
  );
}

export default function Overview({ data }) {
  const { cluster, status, topics, reports, leaders, throughput } = data;
  return (
    <>
      <Tiles cluster={cluster} topics={topics} reports={reports} throughput={throughput} />
      <div className="grid-2">
        <div className="panel"><ThroughputChart points={throughput} /></div>
        <div className="panel">
          <div className="panel-head"><h2>Brokers</h2></div>
          <div className="brokers">
            {[...cluster.brokers].sort((a, b) => a.brokerId.localeCompare(b.brokerId, undefined, { numeric: true })).map(b => (
              <Broker key={b.brokerId} broker={b} report={status?.brokers?.[b.brokerId]} cluster={cluster} />
            ))}
          </div>
        </div>
      </div>
      <div className="panel">
        <div className="panel-head">
          <h2>Partition replicas</h2>
          {topics.length > 0 && (
            <span className="muted">
              {topics.reduce((a, t) => a + t.partitionCount, 0)} partitions · {cluster.underReplicatedPartitions} under-replicated · {cluster.offlinePartitions} offline
            </span>
          )}
        </div>
        {topics.length
          ? <PartitionTable topics={topics} leaders={leaders} />
          : <Empty>No topics yet. Create one on the Topics tab.</Empty>}
      </div>
    </>
  );
}
