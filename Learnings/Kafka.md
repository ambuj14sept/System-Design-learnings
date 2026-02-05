# Apache Kafka: Complete Deep Dive

A comprehensive guide to understanding Apache Kafka internals - from architecture to performance optimizations.

---

## Table of Contents

1. [Core Architecture Overview](#1-core-architecture-overview)
2. [Storage Internals](#2-storage-internals)
3. [Producer Internals](#3-producer-internals)
4. [Consumer Internals](#4-consumer-internals)
5. [Replication & Fault Tolerance](#5-replication--fault-tolerance)
6. [Transactions & Exactly-Once Semantics](#6-transactions--exactly-once-semantics)
7. [Performance Optimizations](#7-performance-optimizations)
8. [Cluster Coordination (ZooKeeper vs KRaft)](#8-cluster-coordination-zookeeper-vs-kraft)
9. [Quick Reference](#9-quick-reference)

---

## 1. Core Architecture Overview

### Two-Layer Architecture

Kafka is built around two main layers:

```
┌─────────────────────────────────────────────────────────────┐
│                      COMPUTE LAYER                          │
│  ┌──────────┐  ┌──────────┐  ┌────────────┐  ┌──────────┐  │
│  │ Producer │  │ Consumer │  │   Kafka    │  │ Connect  │  │
│  │   API    │  │   API    │  │  Streams   │  │   API    │  │
│  └──────────┘  └──────────┘  └────────────┘  └──────────┘  │
├─────────────────────────────────────────────────────────────┤
│                      STORAGE LAYER                          │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              Distributed Commit Log                  │   │
│  │   (Brokers, Topics, Partitions, Segments)           │   │
│  └─────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘
```

### Key Components

| Component | Description |
|-----------|-------------|
| **Broker** | A Kafka server that stores messages and serves clients. A cluster has multiple brokers. |
| **Topic** | Logical category/feed name to which records are published |
| **Partition** | Sub-division of a topic for parallelism. Each partition is an ordered, immutable log |
| **Offset** | Unique, monotonically increasing ID for each message within a partition |
| **Consumer Group** | Set of consumers that cooperatively consume from topics |
| **Replica** | Copy of a partition for fault tolerance |

### Message Flow

```
Producer                        Kafka Cluster                          Consumer
   │                                 │                                     │
   │  1. Send(key, value)           │                                     │
   ├────────────────────────────────►│                                     │
   │                                 │                                     │
   │  2. hash(key) % partitions     │                                     │
   │     → Route to partition       │                                     │
   │                                 │                                     │
   │  3. Write to partition leader  │                                     │
   │     → Replicate to followers   │                                     │
   │                                 │                                     │
   │  4. Ack (based on acks config) │                                     │
   │◄────────────────────────────────│                                     │
   │                                 │                                     │
   │                                 │  5. Consumer polls                  │
   │                                 │◄────────────────────────────────────│
   │                                 │                                     │
   │                                 │  6. Return messages                 │
   │                                 ├────────────────────────────────────►│
   │                                 │                                     │
   │                                 │  7. Commit offset                   │
   │                                 │◄────────────────────────────────────│
```

---

## 2. Storage Internals

### Directory Structure

Each broker stores data in the `log.dirs` directory:

```
/kafka-logs/
├── my-topic-0/                    # Topic "my-topic", Partition 0
│   ├── 00000000000000000000.log   # Segment file (offset 0)
│   ├── 00000000000000000000.index # Offset index
│   ├── 00000000000000000000.timeindex # Time index
│   ├── 00000000000005367851.log   # Segment file (offset 5367851)
│   ├── 00000000000005367851.index
│   ├── 00000000000005367851.timeindex
│   └── leader-epoch-checkpoint
├── my-topic-1/
│   └── ...
└── __consumer_offsets-0/          # Internal topic for consumer offsets
    └── ...
```

### Segments

Partitions are divided into **segments** for efficient management:

```
Partition 0
┌──────────────────────────────────────────────────────────────────┐
│  Segment 0          │  Segment 1          │  Segment 2 (Active)  │
│  (offset 0-999)     │  (offset 1000-1999) │  (offset 2000-...)   │
│  [IMMUTABLE]        │  [IMMUTABLE]        │  [WRITABLE]          │
└──────────────────────────────────────────────────────────────────┘
```

**Segment rolling triggers:**
- Size limit reached (`log.segment.bytes`, default 1GB)
- Time limit reached (`log.roll.ms`, default 7 days)

### Index Files

#### Offset Index (`.index`)

Maps offset → physical position in `.log` file:

```
┌─────────────────────────────────────┐
│ Offset Index (.index)               │
├─────────────────────────────────────┤
│ Relative Offset │ Physical Position │
├─────────────────┼───────────────────┤
│       0         │        0          │
│      100        │      4096         │
│      200        │      8192         │
│      300        │     12288         │
└─────────────────┴───────────────────┘

Note: Not every offset is indexed!
      Controlled by log.index.interval.bytes (default 4KB)
```

**How lookups work:**
1. Binary search in `.index` to find nearest offset entry
2. Sequential scan from that position in `.log` file

#### Time Index (`.timeindex`)

Maps timestamp → offset:

```
┌─────────────────────────────────────┐
│ Time Index (.timeindex)             │
├─────────────────────────────────────┤
│    Timestamp    │      Offset       │
├─────────────────┼───────────────────┤
│  1706000000000  │        0          │
│  1706000060000  │       150         │
│  1706000120000  │       300         │
└─────────────────┴───────────────────┘
```

### Log Compaction

Two retention policies:

#### 1. Delete Policy (default)

```
Before:  [msg1] [msg2] [msg3] [msg4] [msg5] ... [msg1000]
                                                    │
After:   [msg501] [msg502] ... [msg1000]   ←── Older messages deleted
         (after retention.ms or retention.bytes exceeded)
```

#### 2. Compact Policy

```
Before:  [K1:V1] [K2:V1] [K1:V2] [K3:V1] [K2:V2] [K1:V3]
                                                     │
After:   [K3:V1] [K2:V2] [K1:V3]  ←── Only latest value per key retained
```

Compaction is done by a background **log cleaner** thread:
- Scans for partitions with `min.cleanable.dirty.ratio` exceeded
- Copies clean segments, keeping only latest value per key
- Does not block reads/writes

---

## 3. Producer Internals

### Producer Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         KafkaProducer                               │
│                                                                     │
│  ┌─────────────────────────────────────────────────────────────┐   │
│  │                    Main Thread                               │   │
│  │  send(record) → Serializer → Partitioner → RecordAccumulator │   │
│  └─────────────────────────────────────────────────────────────┘   │
│                              │                                      │
│                              ▼                                      │
│  ┌─────────────────────────────────────────────────────────────┐   │
│  │                  Record Accumulator                          │   │
│  │  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐            │   │
│  │  │  Topic-P0   │ │  Topic-P1   │ │  Topic-P2   │            │   │
│  │  │ ┌─────────┐ │ │ ┌─────────┐ │ │ ┌─────────┐ │            │   │
│  │  │ │ Batch 1 │ │ │ │ Batch 1 │ │ │ │ Batch 1 │ │            │   │
│  │  │ ├─────────┤ │ │ ├─────────┤ │ │ └─────────┘ │            │   │
│  │  │ │ Batch 2 │ │ │ │ Batch 2 │ │ │             │            │   │
│  │  │ └─────────┘ │ │ └─────────┘ │ │             │            │   │
│  │  └─────────────┘ └─────────────┘ └─────────────┘            │   │
│  └─────────────────────────────────────────────────────────────┘   │
│                              │                                      │
│                              ▼                                      │
│  ┌─────────────────────────────────────────────────────────────┐   │
│  │                     Sender Thread                            │   │
│  │  Drains batches → Creates ProduceRequests → Sends to Broker  │   │
│  └─────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────┘
```

### Key Configuration Parameters

#### `acks` - Durability Guarantee

```
acks=0: Fire and forget
┌──────────┐        ┌──────────┐
│ Producer │───────►│  Leader  │  (No response waited)
└──────────┘        └──────────┘

acks=1: Leader acknowledgment
┌──────────┐        ┌──────────┐        ┌──────────┐
│ Producer │───────►│  Leader  │───────►│ Follower │
└──────────┘   ◄────│  (Ack)   │        │(Async)   │
               │    └──────────┘        └──────────┘
               │
         Ack after leader writes

acks=all (-1): Full ISR acknowledgment
┌──────────┐        ┌──────────┐        ┌──────────┐
│ Producer │───────►│  Leader  │───────►│ Follower │
└──────────┘   ◄────│  (Ack)   │◄───────│  (Ack)   │
               │    └──────────┘        └──────────┘
               │
         Ack after ALL ISR replicas write
```

#### `batch.size` and `linger.ms`

```
┌────────────────────────────────────────────────────────────┐
│ Batching Decision Logic                                    │
├────────────────────────────────────────────────────────────┤
│                                                            │
│   if (batch.size reached) {                                │
│       send immediately                                     │
│   } else if (linger.ms elapsed) {                         │
│       send whatever is accumulated                         │
│   } else {                                                 │
│       keep accumulating                                    │
│   }                                                        │
│                                                            │
│   Default (Kafka 4.0+):                                    │
│   - batch.size = 16384 bytes (16 KB)                      │
│   - linger.ms = 5 ms                                       │
│                                                            │
└────────────────────────────────────────────────────────────┘
```

#### Other Important Configs

| Config | Default | Description |
|--------|---------|-------------|
| `buffer.memory` | 32MB | Total memory for buffering unsent records |
| `max.block.ms` | 60000 | How long `send()` blocks when buffer is full |
| `compression.type` | none | Compression: none, gzip, snappy, lz4, zstd |
| `retries` | MAX_INT | Number of retries on transient errors |
| `max.in.flight.requests.per.connection` | 5 | Concurrent requests per broker |
| `enable.idempotence` | true (3.0+) | Enable idempotent producer |

### Partitioner

Default partitioning strategy:

```java
if (key != null) {
    partition = hash(key) % numPartitions;  // Murmur2 hash
} else {
    partition = stickyPartitioner();  // Batch to same partition for efficiency
}
```

---

## 4. Consumer Internals

### Consumer Group Protocol

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Kafka Cluster                                │
│                                                                     │
│    ┌─────────────────────────────────────────────────────────┐     │
│    │              Group Coordinator (Broker)                  │     │
│    │                                                          │     │
│    │   • Selected based on: hash(group.id) % 50              │     │
│    │     → partition of __consumer_offsets                    │     │
│    │   • Leader of that partition becomes coordinator         │     │
│    │                                                          │     │
│    └─────────────────────────────────────────────────────────┘     │
│                              │                                      │
│         ┌────────────────────┼────────────────────┐                │
│         │                    │                    │                 │
│         ▼                    ▼                    ▼                 │
│    ┌─────────┐         ┌─────────┐         ┌─────────┐             │
│    │Consumer │         │Consumer │         │Consumer │             │
│    │    1    │         │    2    │         │    3    │             │
│    │(Leader) │         │         │         │         │             │
│    └─────────┘         └─────────┘         └─────────┘             │
│         │                                                           │
│         └── Computes partition assignment for all consumers         │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### Rebalancing Process (Classic Protocol)

```
Step 1: Trigger Event
┌────────────────────────────────────────────────┐
│ • New consumer joins                           │
│ • Consumer leaves/crashes                      │
│ • Consumer misses heartbeat (session.timeout)  │
│ • Topic partition count changes                │
└────────────────────────────────────────────────┘
                    │
                    ▼
Step 2: Stop-the-World (Eager Rebalance)
┌────────────────────────────────────────────────┐
│ All consumers:                                 │
│ 1. Stop processing                             │
│ 2. Commit current offsets                      │
│ 3. Revoke all partition assignments            │
│ 4. Send JoinGroup request to coordinator       │
└────────────────────────────────────────────────┘
                    │
                    ▼
Step 3: Leader Election & Assignment
┌────────────────────────────────────────────────┐
│ Coordinator selects consumer leader            │
│ Leader computes new assignments                │
│ All consumers receive SyncGroup response       │
└────────────────────────────────────────────────┘
                    │
                    ▼
Step 4: Resume Processing
┌────────────────────────────────────────────────┐
│ Consumers resume from last committed offset    │
└────────────────────────────────────────────────┘
```

### Cooperative Rebalancing (Kafka 2.4+)

**Key improvement:** Only affected partitions are revoked, not all partitions.

```
Before (Eager):    P0 P1 P2     →  STOP ALL  →    P0    P1    P2
                   [C1]  [C2]                    [C1]  [C2]  [C3]

After (Cooperative): P0 P1 P2   →  Only P2   →    P0    P1    P2
                     [C1]  [C2]    revoked       [C1]  [C2]  [C3]
                                   from C2
                     ↑ C1 keeps processing P0 throughout!
```

### Offset Management

```
┌─────────────────────────────────────────────────────────────────────┐
│                    __consumer_offsets Topic                         │
│                                                                     │
│   Key: (group_id, topic, partition)                                 │
│   Value: (offset, metadata, timestamp, leader_epoch)                │
│                                                                     │
│   ┌──────────────────────────────────────────────────────────┐     │
│   │ (my-group, orders, 0) → offset: 1000, committed: now     │     │
│   │ (my-group, orders, 1) → offset: 2500, committed: now     │     │
│   │ (my-group, orders, 2) → offset: 800,  committed: now     │     │
│   └──────────────────────────────────────────────────────────┘     │
│                                                                     │
│   • 50 partitions by default                                        │
│   • Compacted (only latest offset per consumer-partition)           │
│   • partition = hash(group_id) % 50                                 │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

**Important:** The committed offset is the **NEXT** offset to read, not the last processed offset:

```
Read message at offset 25 → Commit offset 26
```

### Auto-Commit vs Manual Commit

| Mode | Behavior | Risk |
|------|----------|------|
| Auto-commit | Commits every `auto.commit.interval.ms` (5s default) | May lose messages if crash after commit but before processing |
| Manual sync | `commitSync()` blocks until confirmed | Lower throughput but precise control |
| Manual async | `commitAsync()` non-blocking | May have offset gaps on failures |

---

## 5. Replication & Fault Tolerance

### Core Concepts

```
┌─────────────────────────────────────────────────────────────────────┐
│                    Partition Replication                            │
│                                                                     │
│    Broker 1                Broker 2               Broker 3          │
│   ┌─────────┐            ┌─────────┐            ┌─────────┐        │
│   │ P0      │            │ P0      │            │ P0      │        │
│   │ LEADER  │───────────►│FOLLOWER │───────────►│FOLLOWER │        │
│   │         │  Replicate │         │  Replicate │         │        │
│   │ LEO: 100│            │ LEO: 98 │            │ LEO: 95 │        │
│   └─────────┘            └─────────┘            └─────────┘        │
│       │                                                             │
│       └── ISR = [Broker1, Broker2]  (Broker3 is lagging)           │
│                                                                     │
│   High Watermark (HW) = min(LEO of all ISR) = 98                   │
│   Consumers can only read up to offset 97 (HW - 1)                 │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### Key Terms

| Term | Definition |
|------|------------|
| **LEO (Log End Offset)** | Offset of the next message to be written (tail of log) |
| **HW (High Watermark)** | Offset up to which consumers can read. HW = min(LEO across all ISR) |
| **ISR (In-Sync Replicas)** | Replicas that are "caught up" with the leader |
| **Leader Epoch** | Monotonically increasing number that changes with each leader election |

### Replication Flow

```
1. Producer sends record to Leader
       │
       ▼
2. Leader appends to local log (LEO = 100)
       │
       ▼
3. Followers fetch from leader
   (FetchRequest with their current offset)
       │
       ▼
4. Leader tracks each follower's LEO
       │
       ▼
5. When follower sends NEXT FetchRequest:
   Leader knows previous fetch was persisted
       │
       ▼
6. Leader advances HW when ALL ISR have caught up
       │
       ▼
7. HW is sent to followers in FetchResponse
       │
       ▼
8. Consumers can now read up to new HW
```

**Important:** It takes **2 fetch rounds** for a message to become visible:
- Round 1: Follower fetches the message
- Round 2: Follower's next fetch confirms persistence → Leader advances HW

### ISR Management

A replica is **removed from ISR** if:
- No fetch request received within `replica.lag.time.max.ms` (default: 30s)

A replica is **added back to ISR** when:
- It catches up to the leader's LEO

### Failure Scenarios

#### Follower Failure

```
1. Follower crashes
2. After replica.lag.time.max.ms, removed from ISR
3. Writes continue on remaining ISR
4. When follower recovers:
   - Truncates to last checkpointed HW
   - Catches up from leader
   - Re-added to ISR
```

#### Leader Failure

```
1. Leader crashes
2. Controller detects via ZK session / KRaft heartbeat
3. New leader elected from ISR
4. New leader's LEO becomes the new HW
5. Followers truncate any uncommitted data beyond new HW
```

### Configuration Options

| Config | Default | Description |
|--------|---------|-------------|
| `replication.factor` | 1 | Number of replicas per partition |
| `min.insync.replicas` | 1 | Minimum ISR for `acks=all` to succeed |
| `unclean.leader.election.enable` | false | Allow out-of-sync replica to become leader |

**Trade-off with `min.insync.replicas`:**

```
replication.factor = 3
min.insync.replicas = 2
acks = all

→ Can tolerate 1 broker failure
→ If 2 brokers fail, producers get NotEnoughReplicasException
→ Availability vs Durability trade-off
```

---

## 6. Transactions & Exactly-Once Semantics

### Delivery Guarantees

| Guarantee | Description | How Achieved |
|-----------|-------------|--------------|
| **At-most-once** | Messages may be lost, never duplicated | `acks=0` or no retries |
| **At-least-once** | Messages never lost, may be duplicated | `acks=all` + retries |
| **Exactly-once** | Messages delivered exactly once | Idempotence + Transactions |

### Idempotent Producer

Prevents duplicates within a single partition:

```
┌─────────────────────────────────────────────────────────────────────┐
│                    Idempotent Producer                              │
│                                                                     │
│   Producer                              Broker                      │
│   ┌─────────────┐                      ┌─────────────────────┐     │
│   │ PID: 12345  │                      │ Per-PID State:      │     │
│   │ Seq: 5      │ ─── ProduceReq ────► │ PID 12345:          │     │
│   │             │     (PID, Seq)       │   Partition 0: Seq 4│     │
│   └─────────────┘                      │   Partition 1: Seq 7│     │
│                                        └─────────────────────┘     │
│                                                 │                   │
│   Broker checks: Is incoming seq = last seq + 1?                   │
│   • If yes: Accept, increment stored seq                           │
│   • If seq ≤ stored: Duplicate, reject                             │
│   • If seq > stored + 1: Gap, reject (out of order)                │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘

Config: enable.idempotence=true (default since Kafka 3.0)
```

### Transactions

For atomic writes across multiple partitions:

```
┌─────────────────────────────────────────────────────────────────────┐
│                    Transaction Flow                                 │
│                                                                     │
│  Producer            Transaction           Brokers                  │
│                      Coordinator                                    │
│     │                    │                    │                     │
│     │ 1. InitTxn         │                    │                     │
│     ├───────────────────►│                    │                     │
│     │    (txn.id)        │                    │                     │
│     │                    │                    │                     │
│     │◄───────────────────┤                    │                     │
│     │   (PID, Epoch)     │                    │                     │
│     │                    │                    │                     │
│     │ 2. BeginTxn        │                    │                     │
│     ├───────────────────►│                    │                     │
│     │                    │                    │                     │
│     │ 3. AddPartitions   │                    │                     │
│     ├───────────────────►│                    │                     │
│     │   (topic-partition)│                    │                     │
│     │                    │                    │                     │
│     │ 4. Produce Records │                    │                     │
│     ├────────────────────┼───────────────────►│                     │
│     │                    │                    │                     │
│     │ 5. CommitTxn       │                    │                     │
│     ├───────────────────►│                    │                     │
│     │                    │ 6. Write markers   │                     │
│     │                    ├───────────────────►│                     │
│     │                    │   to all partitions│                     │
│     │                    │                    │                     │
│     │◄───────────────────┤                    │                     │
│     │   Committed        │                    │                     │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### Internal Topics for Transactions

```
__transaction_state (50 partitions, compacted)
┌─────────────────────────────────────────────────────────────┐
│  Key: transactional.id                                      │
│  Value: {PID, epoch, state, partitions[], timeout}          │
│                                                             │
│  States: Empty → Ongoing → PrepareCommit → CompleteCommit  │
│                          → PrepareAbort  → CompleteAbort   │
└─────────────────────────────────────────────────────────────┘
```

### Consumer Isolation Levels

```java
// Read all messages (including uncommitted transactions)
isolation.level = "read_uncommitted"

// Only read committed transactions
isolation.level = "read_committed"
```

With `read_committed`:
- Consumer only sees messages below the **LSO (Last Stable Offset)**
- LSO = lowest offset of any open transaction
- Aborted transaction messages are filtered out

---

## 7. Performance Optimizations

### Why Kafka is Fast

#### 1. Sequential I/O

```
Random I/O:        ~100 IOPS on HDD
Sequential I/O:    ~600 MB/sec on HDD

Kafka ALWAYS appends to end of log → Sequential writes
Kafka reads are sequential scans → Sequential reads
```

#### 2. Page Cache (OS-Level Caching)

```
┌─────────────────────────────────────────────────────────────────────┐
│                    Page Cache Flow                                  │
│                                                                     │
│   Producer                     OS Page Cache              Disk      │
│      │                              │                       │       │
│      │ 1. Write to Kafka           │                       │       │
│      ├─────────────────────────────►│                       │       │
│      │                              │                       │       │
│      │    Data stays in page cache  │                       │       │
│      │    (RAM)                      │                       │       │
│      │                              │ 2. Async flush        │       │
│      │                              ├──────────────────────►│       │
│      │                              │    (background)       │       │
│                                                                     │
│   Consumer (caught up)                                              │
│      │                              │                       │       │
│      │ 3. Read from Kafka          │                       │       │
│      │◄─────────────────────────────┤  Served from cache!   │       │
│      │    No disk access!          │                       │       │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘

Result: For caught-up consumers, there's NO disk read at all!
```

#### 3. Zero-Copy (sendfile)

**Traditional path (4 copies, 4 context switches):**

```
Disk → Kernel Buffer → User Buffer → Socket Buffer → NIC
       (copy 1)        (copy 2)       (copy 3)        (copy 4)
```

**Zero-copy path (2 copies, 2 context switches):**

```
Disk → Page Cache → NIC
       (copy 1)     (copy 2, DMA)

sendfile() syscall bypasses user space entirely!
Java: FileChannel.transferTo()
```

> **Caveat:** Zero-copy doesn't work with SSL/TLS (data must be encrypted in user space)

#### 4. Batching at Multiple Levels

```
Producer Side:
┌─────────────────────────────────────────────────────────────────────┐
│ Individual messages → Batched by partition → Compressed → Sent     │
│                                                                     │
│ [M1] [M2] [M3] → [Batch: M1,M2,M3] → [Compressed] → [Network]      │
└─────────────────────────────────────────────────────────────────────┘

Broker Side:
┌─────────────────────────────────────────────────────────────────────┐
│ Receive batch → Write batch as-is (no decompression!)              │
│ Batches are stored in same format on disk                          │
└─────────────────────────────────────────────────────────────────────┘

Consumer Side:
┌─────────────────────────────────────────────────────────────────────┐
│ Fetch large batches → Decompress on consumer side                  │
│ max.poll.records controls batch size for application               │
└─────────────────────────────────────────────────────────────────────┘
```

#### 5. Compression

| Algorithm | Compression Ratio | Speed | CPU Usage |
|-----------|-------------------|-------|-----------|
| none | 1x | Fastest | Lowest |
| lz4 | ~2-3x | Very Fast | Low |
| snappy | ~2-3x | Very Fast | Low |
| zstd | ~3-5x | Fast | Medium |
| gzip | ~4-6x | Slow | High |

**Recommendation:** `lz4` or `zstd` for most use cases

---

## 8. Cluster Coordination (ZooKeeper vs KRaft)

### ZooKeeper Mode (Legacy)

```
┌─────────────────────────────────────────────────────────────────────┐
│                    ZooKeeper Architecture                           │
│                                                                     │
│   ┌─────────────────────────────────────────────────────────┐      │
│   │              ZooKeeper Ensemble (3-5 nodes)             │      │
│   │                                                         │      │
│   │   Stores:                                               │      │
│   │   • /brokers/ids/[0...N]    - Active brokers            │      │
│   │   • /brokers/topics/[name]  - Topic configurations      │      │
│   │   • /controller             - Current controller ID     │      │
│   │   • /admin/delete_topics    - Topics pending deletion   │      │
│   │   • /cluster/id             - Cluster identifier        │      │
│   │                                                         │      │
│   └─────────────────────────────────────────────────────────┘      │
│                              │                                      │
│            Watches / Ephemeral Nodes                                │
│                              │                                      │
│   ┌──────────┐  ┌──────────┐  ┌──────────┐                         │
│   │ Broker 0 │  │ Broker 1 │  │ Broker 2 │                         │
│   │Controller│  │          │  │          │                         │
│   └──────────┘  └──────────┘  └──────────┘                         │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

**Problems with ZooKeeper:**
- Separate system to operate and monitor
- Metadata split between ZK and brokers
- Controller failover requires full state reload from ZK
- Scalability limits (~200K partitions)

### KRaft Mode (Kafka 3.3+)

```
┌─────────────────────────────────────────────────────────────────────┐
│                    KRaft Architecture                               │
│                                                                     │
│   ┌─────────────────────────────────────────────────────────┐      │
│   │            Controller Quorum (3-5 nodes)                │      │
│   │                                                         │      │
│   │  ┌───────────┐  ┌───────────┐  ┌───────────┐           │      │
│   │  │Controller │  │Controller │  │Controller │           │      │
│   │  │  (Leader) │  │ (Follower)│  │ (Follower)│           │      │
│   │  └───────────┘  └───────────┘  └───────────┘           │      │
│   │        │                                                │      │
│   │        └── __cluster_metadata topic (Raft replicated)  │      │
│   │                                                         │      │
│   └─────────────────────────────────────────────────────────┘      │
│                              │                                      │
│              Metadata pushed to brokers                             │
│                              │                                      │
│   ┌──────────┐  ┌──────────┐  ┌──────────┐                         │
│   │ Broker 0 │  │ Broker 1 │  │ Broker 2 │                         │
│   │          │  │          │  │          │                         │
│   └──────────┘  └──────────┘  └──────────┘                         │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

**Key improvements:**
- Single system to manage
- Metadata in Kafka itself (`__cluster_metadata` topic)
- Event-sourced: new leader already has all state in memory
- Faster failover (milliseconds vs seconds)
- Scales to millions of partitions

### Deployment Modes

```
process.roles configuration:

1. Dedicated Controllers:
   Node 1: process.roles=controller
   Node 2: process.roles=controller
   Node 3: process.roles=controller
   Node 4: process.roles=broker
   Node 5: process.roles=broker

2. Combined Mode (small clusters):
   Node 1: process.roles=controller,broker
   Node 2: process.roles=controller,broker
   Node 3: process.roles=controller,broker
```

---

## 9. Quick Reference

### Complete Message Lifecycle

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         Complete Message Lifecycle                           │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  1. PRODUCE                                                                 │
│     Producer.send(key, value)                                               │
│         │                                                                   │
│         ▼                                                                   │
│     Serialize → Partition (hash(key) % N) → Batch → Compress → Send        │
│         │                                                                   │
│         ▼                                                                   │
│     Leader receives → Append to log → Followers replicate                   │
│         │                                                                   │
│         ▼                                                                   │
│     acks satisfied → Producer callback fired                                │
│                                                                             │
│  2. STORE                                                                   │
│     Message stored in segment file (.log)                                   │
│     Index updated (.index, .timeindex)                                      │
│     Page cache holds recent data                                            │
│     HW advances when ISR catches up                                         │
│                                                                             │
│  3. CONSUME                                                                 │
│     Consumer.poll()                                                         │
│         │                                                                   │
│         ▼                                                                   │
│     Fetch from leader (up to HW only)                                       │
│         │                                                                   │
│         ▼                                                                   │
│     Served from page cache (zero-copy if possible)                          │
│         │                                                                   │
│         ▼                                                                   │
│     Decompress → Deserialize → Return to application                        │
│         │                                                                   │
│         ▼                                                                   │
│     Commit offset to __consumer_offsets                                     │
│                                                                             │
│  4. RETAIN/DELETE                                                           │
│     Based on retention.ms or retention.bytes                                │
│     Or compacted (keep latest per key)                                      │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Kafka vs Redis Streams Comparison

| Aspect | Kafka | Redis Streams |
|--------|-------|---------------|
| **Message Tracking** | Single offset per partition | Per-message with XPENDING (PEL) |
| **Claiming Unacked** | Not possible - rebalance only | XCLAIM / XAUTOCLAIM |
| **Individual Ack** | No (only offset ranges) | Yes (XACK msg_id) |
| **Redelivery Trigger** | Consumer death → rebalance | Timeout + manual claim |
| **Redelivery Scope** | ALL msgs from last committed offset | Specific pending messages |
| **Storage** | Disk-based, unlimited | Memory-based, limited |
| **Throughput** | Very high (millions/sec) | High (100K+/sec) |

### Common Configuration Checklist

#### Producer

```properties
# Durability
acks=all
enable.idempotence=true
max.in.flight.requests.per.connection=5

# Performance
batch.size=16384
linger.ms=5
compression.type=lz4
buffer.memory=33554432
```

#### Consumer

```properties
# Group management
group.id=my-consumer-group
auto.offset.reset=earliest

# Performance
fetch.min.bytes=1
fetch.max.wait.ms=500
max.poll.records=500

# Reliability
enable.auto.commit=false
isolation.level=read_committed
```

#### Broker

```properties
# Replication
default.replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false

# Performance
num.io.threads=8
num.network.threads=3
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
```

---

## Sources

- [Apache Kafka Architecture Deep Dive - Confluent Developer](https://developer.confluent.io/courses/architecture/get-started/)
- [Kafka Storage Internals - Conduktor](https://www.conduktor.io/blog/understanding-kafka-s-internal-storage-and-log-retention)
- [Deep Dive Into Apache Kafka Storage Internals - Strimzi](https://strimzi.io/blog/2021/12/17/kafka-segment-retention/)
- [Kafka Consumer Design - Confluent Documentation](https://docs.confluent.io/kafka/design/consumer-design.html)
- [Consumer Group Protocol - Confluent Developer](https://developer.confluent.io/courses/architecture/consumer-group-protocol/)
- [The High Watermark Offset in Apache Kafka](https://blog.2minutestreaming.com/p/kafka-high-watermark-offset)
- [Kafka ISR, High Watermark & Leader Epoch Deep Dive](https://shayne007.github.io/2025/06/09/Kafka-ISR-High-Watermark-Leader-Epoch-Deep-Dive-Guide/)
- [Kafka Producer Internals - Confluent Blog](https://www.confluent.io/blog/kafka-producer-internals-preparing-event-data/)
- [Kafka Design: Page Cache & Performance](https://www.automq.com/blog/kafka-design-page-cache-performance)
- [Zero Copy in Kafka - NootCode](https://www.nootcode.com/knowledge/en/kafka-zero-copy)
- [Exactly-Once Semantics with Kafka Transactions - Strimzi](https://strimzi.io/blog/2023/05/03/kafka-transactions/)
- [KRaft - Apache Kafka Without ZooKeeper - Confluent](https://developer.confluent.io/learn/kraft/)
- [Why Replace ZooKeeper with Kafka Raft - Confluent Blog](https://www.confluent.io/blog/why-replace-zookeeper-with-kafka-raft-the-log-of-all-logs/)
