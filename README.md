# BLACKBOX

### A Kafka-inspired messaging broker built from scratch in Java

![Java](https://img.shields.io/badge/Java-25-orange?style=flat-square)
![Build](https://img.shields.io/badge/build-Gradle-02303A?style=flat-square)
![Transport](https://img.shields.io/badge/transport-TCP%20%2B%20JSON-blue?style=flat-square)
![Status](https://img.shields.io/badge/status-active%20development-yellow?style=flat-square)

BLACKBOX is a lightweight messaging broker written in Java. It is inspired by the core ideas behind Apache Kafka: **append-only partitioned logs**, **offset-based consumption**, **consumer groups**, and **broker-to-broker communication**.

The project is built without a messaging framework. Its purpose is to implement and understand the mechanisms behind reliable messaging systems, incrementally evolving a single-broker message broker into a distributed event-streaming system.

> **Current status:** The single-broker messaging features are implemented. The multi-broker foundation now includes persistent inter-broker connections, broker metadata exchange and synchronization, heartbeat-based broker health checks, failure detection, and reconnection attempts. **Message replication, leader election, and automatic data failover are not implemented.**

---

## Table of contents

1. [What BLACKBOX can do](#what-blackbox-can-do)
2. [Features](#features)
3. [Architecture](#architecture)
4. [How it works](#how-it-works)
5. [TCP API](#tcp-api)
6. [Quick start](#quick-start)
7. [End-to-end walkthrough](#end-to-end-walkthrough)
8. [Runtime storage](#runtime-storage)
9. [Design decisions](#design-decisions)
10. [Current limitations](#current-limitations)
11. [Implementation status and roadmap](#implementation-status-and-roadmap)
12. [Technology stack](#technology-stack)

---

## What BLACKBOX can do

- Create topics with a configurable number of partitions.
- Publish messages over TCP and receive the assigned partition and offset.
- Fetch messages from a specific partition and offset.
- Create consumer groups, subscribe them to topics, and add or remove consumers.
- Rebalance topic partitions when consumer-group membership or subscriptions change.
- Enforce consumer membership, subscription, and partition ownership during group fetches.
- Persist consumer-group offsets and resume from committed positions.
- Run multiple independent broker processes with separate client and internal ports.
- Establish persistent broker-to-broker TCP connections.
- Exchange broker metadata and merge metadata received from peers.
- Monitor configured peers with periodic heartbeats.
- Detect unavailable brokers and attempt to reconnect automatically.

---

## Features

| Area | Implemented functionality |
|---|---|
| Persistent storage | Append-only binary partition logs using Java NIO `FileChannel`; sequential offsets; offset recovery when logs reopen |
| Topics and partitions | Dynamic topic creation, one log file per partition, startup topic discovery and recovery, partition-numbering validation |
| Producer | Thread-safe round-robin partition selection using `AtomicInteger`; returns the assigned partition and offset |
| Consumer | Offset-based fetching, partition-specific retrieval, group-aware polling, explicit offset commits |
| Offset management | Independent offsets per consumer group, JSON persistence, validation before commit, resume from committed position |
| Consumer-group coordination | Group creation, consumer join/leave, subscriptions, duplicate-member prevention, round-robin assignment, automatic rebalancing |
| Assignment-aware fetching | Validates group membership, topic subscription, and partition ownership before returning messages |
| Client TCP server | Newline-delimited JSON protocol, one thread per client connection, structured error responses |
| Inter-broker networking | Cluster handshake, broker identity and cluster-name validation, persistent peer connections, PING/PONG |
| Broker metadata | Broker metadata model, in-memory registry, metadata exchange and registry synchronization between peers |
| Broker health | Periodic heartbeat checks, `ALIVE` / `UNAVAILABLE` status tracking, reconnection attempts after peer failure |

---

## Architecture

BLACKBOX separates message storage, topic management, producing, consuming, client networking, and cluster communication.

```text
src/main/
├── java/org/blackbox/
│   ├── Main.java
│   ├── message/
│   │   └── Message.java
│   ├── storage/
│   │   └── PartitionLog.java
│   ├── topic/
│   │   └── TopicManager.java
│   ├── producer/
│   │   └── Producer.java
│   ├── consumer/
│   │   ├── Consumer.java
│   │   ├── OffsetManager.java
│   │   ├── ConsumerGroup.java
│   │   ├── ConsumerGroupManager.java
│   │   └── PartitionAssignor.java
│   ├── network/
│   │   └── BlackboxServer.java
│   └── cluster/
│       ├── BrokerMetadata.java
│       ├── BrokerRegistry.java
│       ├── ClusterConfig.java
│       ├── HeartbeatMonitor.java
│       ├── InterBrokerServer.java
│       └── InterBrokerClient.java
└── resources/
    └── config/
        └── cluster.properties
```

### Component responsibilities

| Component | Responsibility |
|---|---|
| `Message` | Immutable message representation |
| `PartitionLog` | Binary append-only message storage and sequential offset management |
| `TopicManager` | Topic creation, partition management, and startup recovery |
| `Producer` | Message publishing and partition selection |
| `Consumer` | Message fetching and group-aware consumption |
| `OffsetManager` | Persistent consumer-group offset tracking |
| `ConsumerGroup` | Group membership and topic-specific partition assignments |
| `ConsumerGroupManager` | Group lifecycle, membership, subscriptions, and rebalancing |
| `PartitionAssignor` | Round-robin partition distribution |
| `BlackboxServer` | Client-facing TCP communication and request routing |
| `BrokerMetadata` | Immutable broker identity and network metadata |
| `BrokerRegistry` | In-memory broker metadata and broker-status registry |
| `ClusterConfig` | Loads and validates cluster configuration |
| `InterBrokerServer` | Accepts and handles broker-to-broker requests |
| `InterBrokerClient` | Establishes, maintains, and reconnects peer connections |
| `HeartbeatMonitor` | Periodically checks broker health and synchronizes peer metadata |
| `Main` | Application initialization, dependency wiring, and lifecycle management |

### Client request flow

```mermaid
flowchart TD
    C[Client application] -->|TCP / newline-delimited JSON| S[BlackboxServer]
    S --> P[Producer]
    S --> CO[Consumer]
    S --> GM[ConsumerGroupManager]
    P --> TM[TopicManager]
    CO --> TM
    CO --> OM[OffsetManager]
    TM --> PL[(PartitionLog)]
    OM --> OJ[(Group offset JSON)]
    GM --> CG[ConsumerGroup]
    GM --> PA[PartitionAssignor]
    PA --> CG
```

Messages are stored in partition-specific append-only logs. Consumer-group progress is stored separately in offset files. Group membership and partition assignments are maintained in memory and recalculated when members or subscriptions change.

> **Persistence distinction:** consumer offsets survive broker restarts. Consumer-group membership and assignments are in memory and must be recreated through the TCP API after a restart.

### Multi-broker topology

The current local cluster uses three independent broker processes. Each process has its own data and offset directories.

```mermaid
flowchart LR
    subgraph Cluster["Cluster: blackbox-local"]
        B1["Broker 1<br/>client 9092<br/>internal 19092"]
        B2["Broker 2<br/>client 9093<br/>internal 19093"]
        B3["Broker 3<br/>client 9094<br/>internal 19094"]
    end
    B1 <--> B2
    B2 <--> B3
    B1 <--> B3
    C[Clients] --> B1
    C --> B2
    C --> B3
```

- Clients connect through a broker's **client port**.
- Brokers communicate with peers through their **internal port**.
- Each broker maintains its own local message logs and consumer-offset files.
- Broker metadata is exchanged between peers and merged into each broker's in-memory registry.
- Heartbeat checks track whether configured peers are reachable.

**Important:** metadata synchronization does not replicate topics, messages, partition logs, or consumer offsets. The brokers are still independent storage nodes.

---

## How it works

### 1. Storage and offsets

Each topic contains one or more partitions. Every partition has its own log file and independent offset sequence.

```text
data/
└── orders/
    ├── partition-0.log
    ├── partition-1.log
    └── partition-2.log
```

Example:

| Partition | Offset | Message |
|---:|---:|---|
| 0 | 0 | Order created |
| 0 | 1 | Payment received |
| 1 | 0 | Order dispatched |
| 2 | 0 | Order cancelled |

Offsets are local to a partition. Therefore, offset `0` can exist in every partition.

Messages are appended using binary serialization. When a partition log is reopened, `PartitionLog` scans existing records to recover the next offset. `TopicManager` rediscovers topics and validates partition numbering during startup.

**Why append-only logs?** Sequential writes are straightforward and efficient, offsets are easy to manage, and recovery can rebuild the next write position from existing records.

### 2. Producer partition selection

The producer currently uses round-robin partition selection backed by an `AtomicInteger`.

```text
Message 1 → Partition 0
Message 2 → Partition 1
Message 3 → Partition 2
Message 4 → Partition 0
Message 5 → Partition 1
Message 6 → Partition 2
```

The publish response includes the selected partition and offset.

> Message keys are stored, but are not currently used to select partitions. The current strategy is round-robin, not key-hash partitioning.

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

> Consumer heartbeats are not implemented yet. If a consumer crashes without sending `LEAVE_GROUP`, it remains registered until it is explicitly removed.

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

All broker processes load the same resource:

`src/main/resources/config/cluster.properties`

```properties
cluster.name=blackbox-local

broker-1.host=localhost
broker-1.port=9092
broker-1.internal-port=19092

broker-2.host=localhost
broker-2.port=9093
broker-2.internal-port=19093

broker-3.host=localhost
broker-3.port=9094
broker-3.internal-port=19094
```

| Broker | Client port | Internal port |
|---|---:|---:|
| broker-1 | 9092 | 19092 |
| broker-2 | 9093 | 19093 |
| broker-3 | 9094 | 19094 |

The client and internal ports separate application traffic from cluster communication.

#### Handshake and persistent connections

A broker initiates a connection to a peer's internal port and sends a handshake containing its broker ID and cluster name.

```text
Broker 1                         Broker 2
   |                                 |
   |--- HANDSHAKE|broker-1|... ----->|
   |<-- HANDSHAKE_OK|broker-2|... ---|
   |                                 |
   |------------- PING ------------>|
   |<------------ PONG --------------|
```

The receiving broker validates the handshake format, cluster name, and remote broker identity. Self-connections and cross-cluster connections are rejected.

After a successful handshake, the TCP connection remains open and is reused for requests such as:

- `PING`
- `GET_METADATA`
- `GET_CLUSTER_METADATA`

Startup connection attempts use retries so brokers can be started in different orders.

#### Broker metadata exchange

Each broker has a `BrokerMetadata` record containing:

- Broker ID
- Cluster name
- Host
- Client port
- Internal port

`BrokerRegistry` stores known broker metadata and each broker's current status. When a broker requests `GET_CLUSTER_METADATA` from a peer, the peer returns the metadata entries currently held in its registry. The receiving broker merges those entries into its own registry.

This is **in-memory metadata synchronization**. It does not create shared storage or replicate topic and message data.

#### Heartbeat monitoring and recovery

`HeartbeatMonitor` periodically checks each configured remote broker using the persistent inter-broker connection.

Current behavior:

1. Send `PING` to a configured peer.
2. If the peer responds, mark it `ALIVE`.
3. Request the peer's cluster metadata and merge the received entries into the local registry.
4. If the peer does not respond, attempt to reconnect using its configured host and internal port.
5. If reconnection fails, mark the peer `UNAVAILABLE`.
6. If reconnection succeeds, register the recovered metadata, mark the peer `ALIVE`, and synchronize metadata again.

The heartbeat monitor currently runs every **5 seconds**.

Example log messages:

```text
PING successful: broker-2
Broker broker-2 status: ALIVE
Synchronized cluster metadata from broker-2. Received 3 broker entries.

Broker broker-2 is not responding. Attempting reconnection...
Broker broker-2 status: UNAVAILABLE
Reconnection to broker-2 failed: Connection refused

Persistent connection established with broker-2
Broker broker-2 status: ALIVE
```

The behavior above was tested in the local three-broker setup by stopping broker 2, observing broker 1 mark it unavailable while broker 3 remained reachable, and then restarting broker 2 and observing it return to `ALIVE`.

> This is broker availability detection and connection recovery, not data failover. If a broker is unavailable, BLACKBOX does not currently redirect its messages to another broker.

---

## TCP API

Clients connect to the broker's **client port** and send one JSON object per line. Each request receives a JSON response. Invalid requests receive a structured error response.

### Supported commands

| Command | Description |
|---|---|
| `CREATE_TOPIC` | Creates a topic with a specified partition count |
| `PUBLISH` | Publishes a message to a topic |
| `FETCH` | Reads from a partition at a specified offset |
| `FETCH_GROUP` | Reads from a group's committed offset after validating membership, subscription, and ownership |
| `COMMIT_OFFSET` | Commits the next offset for a consumer group |
| `CREATE_GROUP` | Creates a consumer group |
| `JOIN_GROUP` | Adds a consumer to a group and triggers rebalancing |
| `LEAVE_GROUP` | Removes a consumer and triggers rebalancing |
| `SUBSCRIBE` | Subscribes a group to a topic and triggers rebalancing |
| `GET_ASSIGNMENTS` | Returns a consumer's partition assignments for a topic |

The commands above are the client-facing API. Inter-broker commands such as `PING`, `GET_METADATA`, and `GET_CLUSTER_METADATA` use the separate internal TCP protocol.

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

Start all three processes. Each process loads the shared cluster configuration, starts its client-facing and internal servers, connects to configured peers, and starts its heartbeat monitor.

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

For the multi-broker workflow:

```text
1. Start broker-1, broker-2, and broker-3.
2. Confirm that each broker establishes peer connections.
3. Confirm PING/PONG requests succeed.
4. Confirm metadata synchronization reports the known broker entries.
5. Stop broker-2.
6. Confirm the other brokers detect the unavailable peer.
7. Restart broker-2.
8. Confirm the connection is re-established and its status returns to ALIVE.
```

---

## Runtime storage

Runtime directories are created automatically and should not be committed to Git.

### Single broker

```text
Blackbox/
├── data/
│   └── <topic>/partition-<n>.log
└── offsets/
    └── <group-id>.json
```

### Multiple brokers

```text
Blackbox/
├── data/
│   ├── broker-1/
│   ├── broker-2/
│   └── broker-3/
└── offsets/
    ├── broker-1/
    ├── broker-2/
    └── broker-3/
```

- `data/` contains the broker's local partition logs.
- `offsets/` contains the broker's local consumer-group offset files.
- Each broker has independent storage.
- Deleting a broker's data and offset directories resets that broker's local persisted state.

---

## Design decisions

| Decision | Reason / trade-off |
|---|---|
| Append-only logs | Simple sequential writes and recovery; log retention and segmentation are future work |
| One log per partition | Independent partition storage and offsets; many partitions create many files |
| Offset means next message to read | Avoids ambiguity when resuming after a restart |
| Explicit offset commits | Supports at-least-once processing; duplicates are possible if a crash occurs before commit |
| Round-robin producer | Simple distribution; does not preserve key-based partition affinity |
| Group state in memory, offsets on disk | Offsets persist, while membership and assignments must be recreated after restart |
| JSON over newline-delimited TCP | Easy to inspect and test manually; less compact than a binary protocol |
| Thread per client connection | Simple concurrency model; may not scale to very high connection counts |
| Separate client and internal ports | Separates application requests from broker-to-broker traffic |
| Persistent peer connections | Avoids reconnecting for each inter-broker request |
| In-memory broker registry | Simple metadata exchange; not durable or consensus-backed |
| Periodic heartbeat checks | Detects unavailable configured peers and triggers reconnection; does not provide data failover |

---

## Current limitations

These are current implementation boundaries:

- **No message replication.** Each broker stores only messages published to that broker.
- **No leader election.** There is no leader/follower partition model.
- **No data failover.** A broker becoming unavailable does not cause its messages to be served by another broker.
- **No shared topic storage.** Topic creation and partition logs are local to each broker.
- **Metadata is in memory.** Broker registry information is not persisted and is rebuilt through peer communication after startup.
- **Static broker configuration.** Heartbeat monitoring checks brokers listed in `cluster.properties`; this is not dynamic service discovery.
- **No consumer heartbeats.** A crashed consumer remains registered until explicitly removed.
- **Group membership and assignments are in memory.** They must be recreated after a broker restart.
- **Round-robin partitioning only.** Message keys are not used to select partitions.
- **No log segmentation, indexing, or retention.** Each partition currently uses a single growing log file.
- **No authentication or encryption.** Neither client nor internal TCP traffic is secured.
- **Simple internal wire format.** Metadata responses use delimiter-separated fields and are not designed for arbitrary values containing those delimiters.

---

## Implementation status and roadmap

### Implemented

| Feature | Status |
|---|---|
| Immutable message model | Implemented |
| Binary append-only partition logs | Implemented |
| Sequential partition offsets and log recovery | Implemented |
| Topic creation and multiple partitions | Implemented |
| Topic discovery and recovery on startup | Implemented |
| Round-robin producer | Implemented |
| Offset-based consumer fetching | Implemented |
| Persistent consumer-group offsets | Implemented |
| Offset commit validation | Implemented |
| Client TCP server and newline-delimited JSON API | Implemented |
| Consumer-group creation and membership management | Implemented |
| Topic subscriptions and round-robin partition assignment | Implemented |
| Automatic consumer-group rebalancing | Implemented |
| Assignment-aware group fetching | Implemented |
| Multiple independent broker processes | Implemented |
| Shared cluster configuration loading and validation | Implemented |
| Broker metadata model and in-memory registry | Implemented |
| Inter-broker handshake and identity validation | Implemented |
| Persistent inter-broker TCP connections | Implemented |
| PING/PONG health checks | Implemented |
| Broker metadata exchange | Implemented |
| Cluster metadata synchronization | Implemented |
| Periodic heartbeat monitoring | Implemented |
| Broker unavailable status tracking | Implemented |
| Automatic reconnection attempts after broker failure | Implemented and locally tested |

### Planned

| Area | Next work |
|---|---|
| Consumer reliability | Consumer heartbeats and automatic removal of inactive members |
| Storage | Log segmentation, indexing, and retention |
| Partitioning | Key-based partition selection |
| Replication | Leader-follower partition model and message replication |
| Replication reliability | Replication acknowledgements and consistency tracking |
| Fault tolerance | Leader election and partition failover |
| Cluster coordination | More robust metadata protocol and durable cluster metadata |
| Security | Authentication and encrypted connections |
| Beyond the broker | Stream processing |

The next major distributed-systems milestone is **partition replication**. It should be implemented only after defining partition ownership, replication acknowledgements, and recovery behavior.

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
| PowerShell | TCP API and local multi-broker testing |

BLACKBOX uses core Java for its broker internals rather than relying on an existing messaging framework.
