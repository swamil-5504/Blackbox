# BLACKBOX

### A Kafka-inspired messaging broker built from scratch in Java

![Java](https://img.shields.io/badge/Java-25-orange?style=flat-square)
![Build](https://img.shields.io/badge/build-Gradle-02303A?style=flat-square)
![Transport](https://img.shields.io/badge/transport-TCP%20%2B%20JSON-blue?style=flat-square)
![Frontend](https://img.shields.io/badge/console-React%20%2B%20Vite-61dafb?style=flat-square)
![Replication](https://img.shields.io/badge/replication-leader%2Ffollower%20%2B%20ISR-2ea44f?style=flat-square)
![Tests](https://img.shields.io/badge/tests-JUnit%205-25a162?style=flat-square)

BLACKBOX is a lightweight messaging broker written in Java. It is inspired by the core ideas behind Apache Kafka: **append-only partitioned logs**, **offset-based consumption**, **consumer groups**, and **broker-to-broker communication**.

The project is built without a messaging framework. Its purpose is to implement and understand the mechanisms behind reliable messaging systems, incrementally evolving a single-broker message broker into a distributed event-streaming system.

> **Current status:** BLACKBOX runs as a replicated multi-broker cluster. Partitions have a leader and followers, writes are acknowledged according to `acks`, a controller elects new leaders when a broker fails, and logs are segmented, indexed, checksummed and subject to retention. Every broker also serves a JSON management API over HTTP. It is a learning project, not a consensus-backed production system: see [Current limitations](#current-limitations).

![BLACKBOX console: overview of a healthy three-broker cluster under load](docs/screenshots/overview.png)

<p align="center"><em>The web console served by every broker: cluster health, live throughput, and every partition's leader, in-sync replicas, high watermark and follower lag.</em></p>

---

## Table of contents

1. [What BLACKBOX can do](#what-blackbox-can-do)
2. [Features](#features)
3. [Architecture](#architecture)
4. [Web console](#web-console)
5. [Fault tolerance in action](#fault-tolerance-in-action)
6. [How it works](#how-it-works)
7. [TCP API](#tcp-api)
8. [Management HTTP API](#management-http-api)
9. [Quick start](#quick-start)
10. [End-to-end walkthrough](#end-to-end-walkthrough)
11. [Testing](#testing)
12. [Runtime storage](#runtime-storage)
13. [Design decisions](#design-decisions)
14. [Current limitations](#current-limitations)
15. [Implementation status and roadmap](#implementation-status-and-roadmap)
16. [Technology stack](#technology-stack)

---

## What BLACKBOX can do

- Create and delete topics with a configurable number of partitions and a replication factor.
- Replicate every partition from its leader to follower brokers and keep an in-sync replica set (ISR).
- Acknowledge writes with `acks=0`, `acks=1` or `acks=all`, with `min.insync.replicas` enforcement.
- Elect a new partition leader automatically when a broker fails, and truncate divergent records when a former leader rejoins.
- Expose only committed records (below the high watermark) to consumers.
- Route records to partitions by key hash (per-key ordering) or round-robin.
- Deduplicate producer retries with producer IDs and sequence numbers.
- Store partitions as segmented logs with sparse offset indexes, CRC32C checksums, torn-write recovery and time/size retention.
- Run consumer groups with heartbeats, session timeouts, automatic expiry of dead members and rebalancing.
- Persist consumer-group offsets and group registrations across restarts.
- Forward requests to the partition leader from any broker; the Java client also talks to leaders directly.
- Inspect cluster health, topics, replicas, consumer groups, throughput and events through a management HTTP API.

---

## Features

| Area | Implemented functionality |
|---|---|
| Storage | Segmented append-only logs (`<baseOffset>.log` + sparse `.index`), CRC32C per record, truncation at the first corrupt record after an unclean shutdown, clean-shutdown checkpoint, time- and size-based retention, migration of the original single-file format |
| Topics and partitions | Controller-managed topic creation and deletion, replica placement across brokers, durable versioned cluster metadata |
| Replication | Leader/follower replicas, long-polling follower fetch, ISR shrink and expand, high watermark, leader epochs and epoch-based follower truncation |
| Fault tolerance | Majority-gated controller, automatic leader election from the ISR, optional unclean leader election, controller failover |
| Producer | Key-hash (murmur2) or round-robin partitioning, `acks` 0/1/all, forwarding to the leader, idempotent retries via producer ID and sequence |
| Consumer | Offset fetches of committed records, group-aware polling, explicit offset commits validated against the log |
| Consumer groups | Membership, subscriptions, heartbeats and session timeouts, round-robin assignment, generations and rebalance history, persisted registrations |
| Client TCP API | Newline-delimited JSON, structured error codes with `retriable` flag and leader hints |
| Java client | `BlackboxClient` (bootstrap discovery, leader cache) and `BlackboxProducer` (retries with backoff, idempotence, ordering) |
| Inter-broker protocol | Authenticated handshake, persistent connections, heartbeats, metadata propagation, replica fetch, broker status exchange |
| Observability | Management HTTP API, per-second throughput history, bounded event log, per-replica lag and ISR status |

---

## Architecture

```text
src/main/java/org/blackbox/
├── Main.java                     process entry point
├── broker/                       Broker (wiring and lifecycle), BrokerConfig, TopicAdmin,
│                                 BrokerRequestHandler (inter-broker dispatch), BrokerStatusReport
├── storage/                      PartitionLog, LogSegment, OffsetIndex, RecordCodec, RecordReader,
│                                 LogRecord, LogConfig, LegacyLogMigrator
├── topic/                        TopicManager (local partition storage), TopicPartition
├── cluster/                      ClusterConfig, ClusterController, MetadataManager, ClusterMetadata,
│                                 TopicMetadata, PartitionMetadata, BrokerRegistry, BrokerMetadata,
│                                 HeartbeatMonitor, InterBrokerServer, InterBrokerClient
├── replication/                  ReplicaManager, ReplicaFetcherManager
├── producer/                     Producer (broker-side produce path), Partitioner
├── consumer/                     Consumer, OffsetManager, ConsumerGroup, ConsumerGroupManager,
│                                 PartitionAssignor
├── network/                      BlackboxServer (client TCP API)
├── http/                         ManagementHttpServer (management HTTP API)
├── client/                       BlackboxClient, BlackboxProducer (Java client library)
├── events/                       EventLog
├── metrics/                      BrokerStats
└── common/                       ErrorCode, BrokerException
frontend/                         React console (Vite); builds into src/main/resources/web
scripts/                          start-cluster.ps1, stop-cluster.ps1
```

### Component responsibilities

| Component | Responsibility |
|---|---|
| `Broker` | Builds and starts every component of one broker process and shuts them down in reverse order |
| `PartitionLog` | Segmented log for one partition replica: append, read, truncate, retention, leader-epoch cache, producer state |
| `TopicManager` | Local partition directories, startup discovery and legacy-format migration |
| `ClusterController` | Runs on every broker; the active one assigns replicas, elects leaders, commits ISR changes and publishes metadata |
| `MetadataManager` | This broker's durable copy of the versioned cluster metadata, with change listeners |
| `ReplicaManager` | Leader and follower state of local replicas: high watermark, ISR proposals, delayed `acks=all` completion, retention |
| `ReplicaFetcherManager` | One fetcher thread per peer, pulling records for partitions that peer leads |
| `Producer` / `Consumer` | Broker-side produce and fetch paths; forward to the leader when this broker is not it |
| `ConsumerGroupManager` | Group lifecycle, heartbeats, expiry and rebalancing |
| `HeartbeatMonitor` | Peer liveness, reconnection and broker metadata sync |
| `BlackboxServer` | Client-facing TCP API |
| `ManagementHttpServer` | JSON management API over HTTP |
| `BlackboxClient` / `BlackboxProducer` | Java client with leader discovery, retries and idempotence |

### Request flow

```mermaid
flowchart TD
    C[Client] -->|TCP JSON| S[BlackboxServer]
    A[Operator / dashboard] -->|HTTP JSON| H[ManagementHttpServer]
    S --> P[Producer]
    S --> CO[Consumer]
    S --> GM[ConsumerGroupManager]
    H --> P
    H --> CO
    P -->|leader here| RM[ReplicaManager]
    P -->|leader elsewhere| IB[InterBrokerClient]
    CO --> RM
    RM --> PL[(PartitionLog segments)]
    F[ReplicaFetcherManager] -->|REPLICA_FETCH| IB
    F --> RM
    CC[ClusterController] --> MM[MetadataManager]
    MM --> RM
```

### Multi-broker topology

```mermaid
flowchart LR
    subgraph Cluster["Cluster: blackbox-local"]
        B1["Broker 1<br/>client 9092<br/>internal 19092<br/>http 8081"]
        B2["Broker 2<br/>client 9093<br/>internal 19093<br/>http 8082"]
        B3["Broker 3<br/>client 9094<br/>internal 19094<br/>http 8083"]
    end
    B1 <--> B2
    B2 <--> B3
    B1 <--> B3
    C[Clients] --> B1
    C --> B2
    C --> B3
```

- Clients connect through any broker's **client port**; requests for a partition led elsewhere are forwarded (or, with the Java client, sent to the leader directly).
- Brokers exchange heartbeats, metadata and replicated records over the **internal port**.
- The **HTTP port** is optional (`<broker>.http-port`, `0` disables it).

---

## Web console

Every broker with an `http-port` serves a React console (and the [management HTTP API](#management-http-api)) on that port. Any broker shows the whole cluster: it collects the status of its peers over the internal protocol. If the broker serving the page goes down, the console switches to another broker's HTTP port on its own.

| Light | Dark |
|---|---|
| ![Overview, light theme](docs/screenshots/overview.png) | ![Overview, dark theme](docs/screenshots/overview-dark.png) |

**Overview.** Brokers alive and quorum, the active controller, under-replicated and offline partition counts, produce and consume rates, and a live chart of records per second produced, consumed and replicated across the cluster, with a table view. Each broker card shows how many partitions it leads and follows, its counters, uptime, heartbeat age and latency. The partition table lists every partition's leader, leader epoch, replicas (leader solid, in-sync filled, out-of-sync dashed), log start, high watermark, log end, worst follower lag, size on disk and segment count.

**Topics.** Create topics with a partition count and replication factor, see committed records and size per topic, browse or delete them.

![Topics view](docs/screenshots/topics.png)

**Messages.** Produce records with a key, explicit partition and `acks` level, singly or in bursts of up to 5,000. Browse any partition by offset; JSON values are pretty-printed, and paging follows the high watermark.

![Messages view: produce form and partition browser](docs/screenshots/messages.png)

**Consumer groups.** Members with their last heartbeat, generation and session timeout, which consumer owns which partition, committed offsets against the high watermark (lag), and the recent rebalance history.

![Consumer groups view](docs/screenshots/consumer-groups.png)

**Events.** Broker failures and recoveries, leader elections, ISR shrink and expand, rebalances, retention and topic changes from all brokers, filterable by severity, category and broker.

The console is written in React and built with Vite (`frontend/`). The build output is committed under `src/main/resources/web`, so building and running the broker needs only Java:

```bash
cd frontend
npm install
npm run dev     # http://localhost:5173 with hot reload, proxies /api to broker-1
npm run build   # writes src/main/resources/web
```

---

## Fault tolerance in action

The screenshots below are from a real run: `demo-traffic.ps1` was producing about 30 records per second with `acks=all` and a consumer group was reading, when broker-3, the leader of `orders-1`, was stopped with `.\scripts\stop-cluster.ps1 -Brokers broker-3`.

![Overview while broker-3 is down: 2 of 3 brokers alive, 4 under-replicated partitions, orders-1 now led by broker-2 at epoch 2](docs/screenshots/failover.png)

```mermaid
sequenceDiagram
    participant B3 as broker-3 (leader of orders-1, epoch 1)
    participant B1 as broker-1 (controller)
    participant B2 as broker-2 (follower of orders-1)
    participant C as Producers
    Note over B3: process stopped (log end 1864)
    B1->>B3: PING fails for 6 s
    B1->>B1: broker-3 UNAVAILABLE, shrink ISRs
    B1->>B1: orders-1 elect broker-2 from the ISR at epoch 2
    B1->>B2: UPDATE_METADATA
    B2->>B2: leader of orders-1 at epoch 2 (high watermark 1864)
    C->>B2: retries reach the new leader, writes continue
    Note over B3: restarted
    B3->>B3: briefly assumes its old epoch-1 role from local metadata
    B1->>B3: UPDATE_METADATA (epoch 2)
    B3->>B2: EPOCH_END_OFFSET for epoch 1, truncate if diverged
    B3->>B2: REPLICA_FETCH until caught up
    B1->>B1: ISR expand, broker-3 back in sync
```

1. **Detection.** Peers stop getting `PONG` from broker-3. After `broker.session.timeout.ms` (6 s) it is `UNAVAILABLE`: red card, `2 / 3` brokers alive.
2. **Election.** The controller (broker-1: the lowest-ID live broker, with a majority) removes broker-3 from every ISR and elects broker-2, an in-sync replica, as leader of `orders-1`, bumping the leader epoch from 1 to 2. Partitions where broker-3 was only a follower keep their leader but are now **under-replicated** (amber rows, `broker-3 · out`). No partition goes offline.
3. **No data loss.** broker-3 stopped with log end offset 1864. broker-2 took over with a high watermark of 1864: every record that was ever acknowledged with `acks=all` or shown to a consumer was already on it, and writes continued from there (the high watermark kept rising to 1891 and beyond while broker-3 was down).
4. **Clients keep going.** Producers that hit the old leader get a connection error or `NOT_LEADER`, refresh metadata and retry on broker-2. Idempotent producers do not create duplicates. The throughput chart shows a short dip, then recovery.
5. **Fencing on return.** When broker-3 restarts it first loads its own last known metadata and briefly acts as leader at epoch 1; as soon as the cluster metadata (epoch 2) arrives it becomes a follower. Anything it might have written at the old epoch could never be committed: the rest of the cluster only accepts the higher epoch.
6. **Catch-up.** broker-3 asks broker-2 where epoch 1 ended, truncates anything beyond that, fetches the rest and is re-admitted to the ISR. Within seconds every partition is healthy again.

The event log records each step:

![Events view: broker-3 unavailable, ISR shrink, leader election, broker-3 restart and fencing, ISR expand](docs/screenshots/events.png)

Read bottom to top: the consumer group rebalances as its two members join, then broker-3 misses heartbeats, ISRs shrink, broker-2 is elected leader of `orders-1` at epoch 2, broker-3 restarts, becomes a follower at epoch 2, and the ISRs expand back to three replicas.

These scenarios are also covered by automated integration tests that run real brokers in-process (see [Testing](#testing)).

---

## How it works

### 1. Storage and offsets

Each partition replica is a directory of segments:

```text
data/<broker>/orders/partition-0/
├── 00000000000000000000.log      records with offsets 0 ..
├── 00000000000000000000.index    sparse offset → byte position index
├── 00000000000000052113.log      next segment, rolled at log.segment.bytes
├── 00000000000000052113.index
└── log-state.json                clean-shutdown checkpoint (epochs, producer state)
```

Each record is framed as `length | crc32c | magic | offset | timestamp | leaderEpoch | sequence | producerId | key | value`. After an unclean shutdown every segment is scanned and truncated at the first record whose checksum or offset is invalid, so a torn write never hides earlier records. Retention deletes whole segments older than `log.retention.ms` or beyond `log.retention.bytes`.

Offsets are local to a partition, and an offset always means "the next record to read".

Logs in the original single-file format (`partition-N.log`) are migrated to segments on startup; the old file is kept with a `.migrated` suffix.

### 2. Producer partitioning and acknowledgements

With the default `key-hash` partitioner, records with the same key always land in the same partition (murmur2 hash), which preserves per-key ordering. Records without a key, or every record with `round-robin`, are spread across partitions.

| `acks` | The producer is answered when |
|---|---|
| `0` | Immediately; no response is sent (TCP) |
| `1` | The leader has appended the record |
| `all` | Every ISR member has the record (the high watermark passed it); refused with `NOT_ENOUGH_REPLICAS` while the ISR is smaller than `min.insync.replicas` |

Records carrying a `producerId` and `sequence` are deduplicated by the leader: a retry of a record already written returns the original offset with `"duplicate": true`.

### 3. Consumer groups and rebalancing

A consumer group allows multiple consumers to share the work of reading a topic. Each group maintains its own membership, assignments, and committed offsets.

Example group:

```text
payment-service
├── consumer-1
├── consumer-2
└── consumer-3
```

`PartitionAssignor` distributes partitions cyclically. For six partitions and three consumers:

```text
consumer-1 → [0, 3]
consumer-2 → [1, 4]
consumer-3 → [2, 5]
```

Rebalancing is triggered when a consumer joins, a consumer leaves, or a group's topic subscription changes.

Example after removing `consumer-2`:

```text
Before:
consumer-1 → [0, 3]
consumer-2 → [1, 4]
consumer-3 → [2, 5]

After:
consumer-1 → [0, 2, 4]
consumer-3 → [1, 3, 5]
```

Assignments are stored per topic and can be queried with `GET_ASSIGNMENTS`.

> Consumers send `HEARTBEAT` (fetches and assignment queries also count). A consumer that shows no liveness for `consumer.session.timeout.ms` is removed and the group rebalances. Group IDs and subscriptions are persisted; members must rejoin after a broker restart.

### 4. Assignment-aware fetching

Before serving `FETCH_GROUP`, the broker validates:

1. The consumer belongs to the requested group.
2. The group is subscribed to the requested topic.
3. The requested partition is assigned to that consumer.

A consumer attempting to fetch a partition assigned to another member receives an error instead of the messages.

### 5. Offset management

Each consumer group stores its progress independently. Offset data is persisted as JSON, with one file per group.

```text
offsets/
├── payment-service.json
└── analytics-service.json
```

Example:

```json
{
  "orders": {
    "0": 4,
    "1": 5,
    "2": 2
  },
  "payments": {
    "0": 4
  }
}
```

An offset represents the **next message to read**, not the last message processed.

1. A consumer reads offset `3`.
2. After processing it, the consumer commits offset `4`.
3. The next group fetch starts at offset `4`.
4. After a broker restart, the consumer can resume from the persisted offset once its group membership is recreated.

Because commits are explicit, a consumer that crashes after processing a message but before committing may process that message again. This is **at-least-once** behavior.

### 6. Inter-broker communication

#### Cluster configuration

All broker processes load the same file, `src/main/resources/config/cluster.properties` (or the file named by `-Dblackbox.config` / `BLACKBOX_CONFIG`):

```properties
cluster.name=blackbox-local

broker-1.host=localhost
broker-1.port=9092
broker-1.internal-port=19092
broker-1.http-port=8081

broker-2.host=localhost
broker-2.port=9093
broker-2.internal-port=19093
broker-2.http-port=8082

broker-3.host=localhost
broker-3.port=9094
broker-3.internal-port=19094
broker-3.http-port=8083

# optional tuning, defaults shown
# default.replication.factor=3
# min.insync.replicas=2
# default.acks=1
# producer.partitioner=key-hash
# broker.heartbeat.interval.ms=2000
# broker.session.timeout.ms=6000
# replica.lag.time.max.ms=10000
# log.segment.bytes=1048576
# log.retention.ms=604800000
```

| Broker | Client port (TCP API) | Internal port (brokers) | HTTP port (console + API) |
|---|---:|---:|---:|
| broker-1 | 9092 | 19092 | 8081 |
| broker-2 | 9093 | 19093 | 8082 |
| broker-3 | 9094 | 19094 | 8083 |

#### Handshake and persistent connections

A broker opens a TCP connection to a peer's internal port and sends a JSON handshake with its broker ID and cluster name. Every later request on that connection is a JSON line with a `type`.

```mermaid
sequenceDiagram
    participant B1 as broker-1
    participant B2 as broker-2
    B1->>B2: {"type":"HANDSHAKE","brokerId":"broker-1","clusterName":"blackbox-local"}
    B2->>B1: {"type":"HANDSHAKE_OK","brokerId":"broker-2"}
    loop every heartbeat interval
        B1->>B2: PING
        B2->>B1: PONG (with metadata version)
    end
    B1->>B2: REPLICA_FETCH / UPDATE_METADATA / CONTROLLER_REQUEST / BROKER_STATUS ...
```

The receiving broker rejects malformed handshakes, other clusters, unknown broker IDs and self-connections. Connections are pooled and reused; a broken connection is discarded and re-established on the next request, so brokers can start in any order.

#### Broker metadata exchange

Each broker has a `BrokerMetadata` record containing:

- Broker ID
- Cluster name
- Host
- Client port
- Internal port
- HTTP port (`0` when the management API is disabled)

`BrokerRegistry` stores known broker metadata and each broker's current status. When a broker requests `GET_CLUSTER_METADATA` from a peer, the peer returns the metadata entries currently held in its registry. The receiving broker merges those entries into its own registry.

This registry covers broker identities and health only. Topic, partition and leadership metadata is handled separately by the controller and `MetadataManager` (see [Controller and failover](#8-controller-and-failover)).

#### Heartbeat monitoring and recovery

`HeartbeatMonitor` pings every configured peer every `broker.heartbeat.interval.ms` (2 s by default):

1. A successful `PING` marks the peer `ALIVE`, records its latency and metadata version, and merges its broker metadata.
2. A failed `PING` is also a reconnection attempt: the broken connection is dropped and the next ping reconnects.
3. A peer that has not answered for `broker.session.timeout.ms` (6 s by default) is marked `UNAVAILABLE` and a `BROKER_UNAVAILABLE` event is recorded.
4. When it answers again it is marked `ALIVE` and a `BROKER_RECOVERED` event is recorded.

Broker status feeds the controller: an `UNAVAILABLE` broker is removed from the ISRs, and partitions it led get a new leader (see [Fault tolerance in action](#fault-tolerance-in-action)).

### 7. Replication

Every partition has a replica list, a leader and an ISR, decided by the controller.

- **Leader** appends records stamped with its leader epoch and tracks each follower's log end offset from its fetch requests. The **high watermark** is the smallest log end offset in the ISR; only records below it are visible to consumers.
- **Followers** long-poll the leader with `REPLICA_FETCH`. After a leadership change a follower asks the new leader for the end offset of its latest epoch and truncates records the new leader never had.
- A follower that does not catch up within `replica.lag.time.max.ms` is proposed for removal from the ISR; one that catches up is proposed for re-admission. The controller commits ISR changes.

An `acks=all` write, end to end:

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader (broker-1)
    participant F1 as Follower (broker-2)
    participant F2 as Follower (broker-3)
    C->>L: PUBLISH orders key=customer-7 acks=all
    L->>L: append at offset 42 (epoch 3), LEO = 43
    F1->>L: REPLICA_FETCH from offset 42 (long poll)
    L-->>F1: record 42
    F2->>L: REPLICA_FETCH from offset 42
    L-->>F2: record 42
    F1->>L: REPLICA_FETCH from offset 43 (acknowledges 42)
    F2->>L: REPLICA_FETCH from offset 43
    L->>L: every ISR member has 43, high watermark = 43
    L-->>C: OK partition 0, offset 42
    Note over L,F2: Consumers can now read offset 42
```

### 8. Controller and failover

Every broker runs a `ClusterController`, but only one is active: the broker with the lowest ID among the brokers it sees alive, and only while it sees a strict majority of the configured brokers. The active controller:

- places replicas for new topics and deletes topics,
- elects a new leader from the ISR when a leader's broker becomes unavailable (from outside the ISR only with `unclean.leader.election=true`),
- commits ISR shrink/expand proposals,
- publishes a new metadata version to every broker, which persists it before applying it.

This is not a consensus protocol: under asymmetric network failures two brokers can briefly both act as controller. Conflicting metadata is resolved deterministically, and `acks=all` safety rests on leader epochs, the ISR and the high watermark rather than on controller uniqueness. See [Fault tolerance in action](#fault-tolerance-in-action) for a recorded failover.

---

## TCP API

Clients connect to the broker's **client port** and send one JSON object per line. Each request receives a JSON response. Invalid requests receive a structured error response.

### Supported commands

| Command | Description |
|---|---|
| `CREATE_TOPIC` | Creates a topic (`partitions`, optional `replicationFactor`) |
| `DELETE_TOPIC` | Deletes a topic on every broker |
| `LIST_TOPICS` | Lists topic names |
| `METADATA` | Brokers, controller, topics with leaders, replicas and ISRs |
| `PUBLISH` | Publishes a record (`key`, `value`, optional `partition`, `acks`, `producerId`, `sequence`, `partitioner`) |
| `FETCH` | Reads committed records from a partition at an offset |
| `FETCH_GROUP` | Reads from a group's committed offset after validating membership, subscription and ownership |
| `COMMIT_OFFSET` | Commits the next offset for a consumer group |
| `CREATE_GROUP` | Creates a consumer group |
| `JOIN_GROUP` | Adds a consumer to a group and triggers rebalancing; returns the session timeout |
| `HEARTBEAT` | Keeps a consumer's membership alive |
| `LEAVE_GROUP` | Removes a consumer and triggers rebalancing |
| `SUBSCRIBE` | Subscribes a group to a topic and triggers rebalancing |
| `GET_ASSIGNMENTS` | Returns a consumer's partition assignments for a topic |

Errors have the form `{"status":"ERROR","errorCode":"NOT_LEADER","retriable":true,"message":...}`. `NOT_LEADER` errors also carry `leader`, `leaderHost` and `leaderPort`.

Inter-broker commands (`PING`, `UPDATE_METADATA`, `CONTROLLER_REQUEST`, `REPLICA_FETCH`, `EPOCH_END_OFFSET`, `BROKER_STATUS`, ...) use the separate internal port.

### Request examples

**Create a topic**

```json
{
  "command": "CREATE_TOPIC",
  "topic": "orders",
  "partitions": 3
}
```

**Publish a message**

```json
{
  "command": "PUBLISH",
  "topic": "orders",
  "key": "user-101",
  "value": "New order created"
}
```

Example response:

```json
{
  "partition": 0,
  "offset": 0,
  "status": "OK"
}
```

**Fetch from a partition**

```json
{
  "command": "FETCH",
  "topic": "orders",
  "partition": 0,
  "offset": 0,
  "limit": 10
}
```

**Create a consumer group**

```json
{
  "command": "CREATE_GROUP",
  "groupId": "payment-service"
}
```

**Subscribe a group to a topic**

```json
{
  "command": "SUBSCRIBE",
  "groupId": "payment-service",
  "topic": "orders"
}
```

**Join a group**

```json
{
  "command": "JOIN_GROUP",
  "groupId": "payment-service",
  "consumerId": "consumer-1"
}
```

**Get partition assignments**

```json
{
  "command": "GET_ASSIGNMENTS",
  "groupId": "payment-service",
  "consumerId": "consumer-1",
  "topic": "orders"
}
```

**Fetch as a group member**

```json
{
  "command": "FETCH_GROUP",
  "groupId": "payment-service",
  "consumerId": "consumer-1",
  "topic": "orders",
  "partition": 0,
  "limit": 10
}
```

**Commit an offset**

```json
{
  "command": "COMMIT_OFFSET",
  "groupId": "payment-service",
  "topic": "orders",
  "partition": 0,
  "offset": 5
}
```

**Leave a group**

```json
{
  "command": "LEAVE_GROUP",
  "groupId": "payment-service",
  "consumerId": "consumer-1"
}
```

---

## Management HTTP API

When a broker has an `http-port`, it serves a JSON API. Every broker serves the whole API; `/api/cluster/status` collects the status of every broker over the internal protocol.

| Method and path | Description |
|---|---|
| `GET /api/health` | Liveness, controller, metadata version, uptime |
| `GET /api/config` | Effective broker settings |
| `GET /api/cluster` | Brokers with health, controller, quorum, under-replicated and offline partition counts |
| `GET /api/status` | This broker's status report: counters, replicas with follower lag, groups, recent events |
| `GET /api/cluster/status` | Status reports of every broker; unreachable brokers are reported with an `error` |
| `GET /api/metrics?seconds=60` | Totals and per-second produced/consumed/replicated history |
| `GET /api/events?limit=100` | Recent events (failures, elections, ISR changes, rebalances) |
| `GET /api/groups` | Consumer groups coordinated by this broker |
| `GET /api/topics` | All topics with partition leaders, replicas and ISRs |
| `POST /api/topics` | Create a topic: `{"name":"orders","partitions":3,"replicationFactor":3}` → `201` |
| `GET /api/topics/{topic}` | One topic with per-partition log start, high watermark and log end offsets |
| `DELETE /api/topics/{topic}` | Delete a topic |
| `POST /api/topics/{topic}/messages` | Publish: `{"value":"...","key":"...","partition":0,"acks":"all"}` |
| `GET /api/topics/{topic}/partitions/{p}/messages?offset=0&limit=100` | Read committed records |

Errors use the TCP error body with an HTTP status: `400` invalid request, `404` unknown topic/partition/group, `409` topic exists, `503` retriable cluster conditions, `504` timeout. `Access-Control-Allow-Origin` is set from `http.cors.allowed.origin` (default `*`).

```bash
curl localhost:8081/api/cluster
curl -X POST localhost:8081/api/topics -d '{"name":"orders","partitions":3}'
curl -X POST localhost:8081/api/topics/orders/messages -d '{"key":"order-1","value":"created"}'
curl "localhost:8082/api/topics/orders/partitions/0/messages?offset=0"
```

---

## Quick start

### Prerequisites

- JDK 25
- Git
- Gradle Wrapper (included)
- IntelliJ IDEA (recommended)

### Clone and build

```bash
git clone <repository-url>
cd Blackbox
```

Windows PowerShell:

```powershell
.\gradlew.bat clean build
```

Linux/macOS:

```bash
./gradlew clean build
```

### Start the cluster and open the console (Windows)

```powershell
.\scripts\start-cluster.ps1            # builds, starts broker-1..3 in the background
start http://localhost:8081            # web console (any broker: 8081, 8082, 8083)
.\scripts\stop-cluster.ps1 -Brokers broker-2   # stop one broker to watch failover
.\scripts\start-cluster.ps1 -Brokers broker-2 -NoBuild   # bring it back
.\scripts\stop-cluster.ps1             # stop everything
```

Logs go to `logs/<broker>.log`.

To see the console come alive, generate traffic: producers writing to `orders` and `payments` at a rate that rises and falls, plus a two-member consumer group `billing` that polls and commits.

```powershell
.\scripts\demo-traffic.ps1 -Seconds 300
```

On Linux or macOS, start each broker with `./gradlew installDist` and `build/install/Blackbox/bin/Blackbox broker-1 9092 data/broker-1 offsets/broker-1` (and likewise for broker-2 and broker-3).

### Run one broker

Run `org.blackbox.Main` from IntelliJ. With no arguments, it uses the default broker ID, client port, data directory, and offset directory. The corresponding broker must exist in `cluster.properties`.

### Run three brokers

Each broker runs as a separate Java process. The program arguments are:

```text
<broker-id> <client-port> <data-directory> <offset-directory>
```

Configure three IntelliJ run configurations:

| Broker | Program arguments |
|---|---|
| broker-1 | `broker-1 9092 data/broker-1 offsets/broker-1` |
| broker-2 | `broker-2 9093 data/broker-2 offsets/broker-2` |
| broker-3 | `broker-3 9094 data/broker-3 offsets/broker-3` |

Start all three processes. Each broker connects to its peers; once a majority is up the controller becomes active and topics can be created. Stopping a broker moves leadership of its partitions to another in-sync replica.

Cluster-wide settings live in `cluster.properties` next to the broker addresses, for example `default.replication.factor`, `min.insync.replicas`, `default.acks`, `producer.partitioner`, `log.segment.bytes`, `log.retention.ms`, `consumer.session.timeout.ms` and `unclean.leader.election`. Point `-Dblackbox.config=<file>` (or `BLACKBOX_CONFIG`) at a file on disk to use your own. `GET /api/config` shows the effective values.

### Send a first request

Linux/macOS using `nc`:

```bash
echo '{"command":"CREATE_TOPIC","topic":"orders","partitions":3}' | nc localhost 9092
```

Windows PowerShell:

```powershell
$c = New-Object System.Net.Sockets.TcpClient("localhost", 9092)
$s = $c.GetStream()
$w = New-Object System.IO.StreamWriter($s)
$w.AutoFlush = $true
$r = New-Object System.IO.StreamReader($s)

$w.WriteLine('{"command":"CREATE_TOPIC","topic":"orders","partitions":3}')
$r.ReadLine()

$c.Close()
```

---

## End-to-end walkthrough

A sample workflow using the client-facing API:

```text
1. CREATE_TOPIC      orders, 3 partitions
2. PUBLISH ×6        messages are distributed across partitions 0, 1, 2
3. CREATE_GROUP      payment-service
4. SUBSCRIBE         payment-service → orders
5. JOIN_GROUP        consumer-1
6. GET_ASSIGNMENTS   consumer-1 → [0, 1, 2]
7. JOIN_GROUP        consumer-2
8. GET_ASSIGNMENTS   consumer-1 and consumer-2 → rebalanced assignments
9. FETCH_GROUP       consumer-1 fetches an assigned partition
10. FETCH_GROUP      consumer-1 requests another member's partition → rejected
11. COMMIT_OFFSET    commits the next offset to read
12. LEAVE_GROUP      consumer-2 leaves and assignments are recalculated
```

For the replication and failover workflow:

```text
1. Start broker-1, broker-2 and broker-3.
2. CREATE_TOPIC orders with 3 partitions and replication factor 3.
3. PUBLISH with acks=all; GET /api/topics/orders shows equal high watermarks.
4. Stop the leader of partition 0.
5. GET /api/cluster shows the broker UNAVAILABLE; the partition has a new leader and a smaller ISR.
6. Keep publishing: clients are redirected to the new leader.
7. Restart the stopped broker: it truncates to the new leader, catches up and rejoins the ISR.
```

---

## Testing

```bash
./gradlew test        # or .\gradlew.bat test
```

| Suite | What it covers |
|---|---|
| `PartitionLogTest` | Appends, reads, segment rolling, index lookups, recovery from torn writes, truncation, retention, leader-epoch cache, producer deduplication |
| `TopicManagerTest` | Topic discovery, reserved names, migration of the original single-file log format |
| `ConsumerGroupManagerTest` | Membership, subscriptions, assignment, rebalancing, heartbeat expiry, persisted groups |
| `ReplicationIntegrationTest` | Real 3-broker clusters in-process: `acks=all` replication to every follower, `acks` 0/1/all with ISR shrink and expand, committed-only reads, leader failover without data loss, truncation of an old leader's unreplicated records |
| `ManagementHttpServerTest` | The HTTP API end to end (topic lifecycle, produce and fetch, cluster status, errors, unreachable peers) and serving the console |

`TestCluster` starts brokers on free ports with their own temporary directories, so integration tests run in parallel with nothing else to set up.

---

## Runtime storage

Runtime directories are created automatically and should not be committed to Git.

```text
data/<broker>/
├── __cluster/
│   ├── metadata.json             latest cluster metadata version seen by this broker
│   └── high-watermarks.json      high watermark checkpoint
└── <topic>/
    ├── topic.id                  ties local data to the cluster topic ID
    └── partition-<n>/            segments, indexes, log-state.json
offsets/<broker>/
├── <group-id>.json               committed offsets {"topic": {"partition": nextOffset}}
└── groups/registry.json          group IDs and subscriptions
```

Deleting a broker's directories resets that broker; on restart it re-replicates its partitions from their leaders.

---

## Design decisions

| Decision | Reason / trade-off |
|---|---|
| Segmented logs with sparse indexes | Retention deletes whole files and seeks are cheap; more files per partition |
| CRC32C per record | Recovery can tell a torn write from valid data; costs 4 bytes and a checksum per record |
| Pull-based replication | Followers control their pace and leaders learn follower progress from fetches, as in Kafka |
| High watermark visibility | Consumers never see records that could be lost in a failover |
| Majority-gated, lowest-ID controller | Simple, deterministic and avoids minority-side elections; not linearizable |
| Leader epochs | Let a returning broker discard records the new leader never had |
| Idempotent producer sequences | Retries after timeouts or failover do not create duplicates |
| JSON over newline-delimited TCP | Easy to inspect and test manually; less compact than a binary protocol |
| Group coordination per broker | Simple; a group must be used through the same broker |
| JDK `HttpServer` for management | No extra dependency; adequate for operational traffic, not for high request rates |

---

## Current limitations

- **No consensus.** The controller is chosen from heartbeat views, not by Raft or ZooKeeper; brief dual controllers are possible under asymmetric partitions.
- **Static membership.** Brokers are listed in `cluster.properties`; there is no dynamic join, partition reassignment or rebalancing of leaders.
- **Broker-local consumer groups.** A group and its offsets live on the broker the clients use for it; they are not replicated.
- **No transactions or exactly-once delivery.** Idempotence covers producer retries only; consumption is at-least-once.
- **No authentication or encryption** on any port, including the management API.
- **JSON wire format** on every protocol; fine for learning and inspection, not for throughput.

---

## Implementation status and roadmap

### Implemented

| Feature | Status |
|---|---|
| Single-broker messaging, topics, partitions, consumer groups, offsets | Implemented |
| Client TCP API and Java client library | Implemented |
| Segmented logs, offset indexes, checksums, recovery, retention | Implemented |
| Key-hash partitioning | Implemented |
| Consumer heartbeats and expiry of inactive members | Implemented |
| Durable, versioned cluster metadata | Implemented |
| Leader/follower replication with ISR and high watermark | Implemented |
| `acks` 0/1/all and `min.insync.replicas` | Implemented |
| Controller, leader election and failover | Implemented |
| Leader epochs and follower truncation | Implemented |
| Idempotent producer | Implemented |
| Management HTTP API, metrics and event log | Implemented |
| React web console with automatic broker failover | Implemented |
| Integration tests on real in-process clusters | Implemented |

### Planned

| Area | Next work |
|---|---|
| Cluster coordination | Consensus-backed controller (Raft) |
| Operations | Partition reassignment and preferred-leader balancing |
| Consumer groups | Replicated group coordination and offsets |
| Security | Authentication and TLS |
| Beyond the broker | Transactions and stream processing |

---

## Technology stack

| Technology | Purpose |
|---|---|
| Java 25 | Core implementation |
| Gradle | Build automation and dependency management |
| Java NIO | File-based storage |
| `FileChannel` | Binary partition-log persistence |
| TCP sockets | Client-server and inter-broker communication |
| Jackson | JSON serialization and deserialization |
| JDK `HttpServer` | Management HTTP API and console hosting |
| React + Vite | Web console |
| JUnit 5 | Unit and in-process multi-broker integration tests |
| PowerShell | TCP API and local multi-broker testing |

BLACKBOX uses core Java for its broker internals rather than relying on an existing messaging framework.
