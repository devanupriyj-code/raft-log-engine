# Raft Log Engine

[![CI](https://github.com/devanupriyj-code/raft-log-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/devanupriyj-code/raft-log-engine/actions/workflows/ci.yml)
![Java 21](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)
![Maven](https://img.shields.io/badge/Maven-3.9%2B-C71A36?logo=apachemaven&logoColor=white)
![gRPC + Protobuf](https://img.shields.io/badge/Transport-gRPC%20%2B%20Protobuf-244C5A)
[![GitHub Issues](https://img.shields.io/github/issues/devanupriyj-code/raft-log-engine)](https://github.com/devanupriyj-code/raft-log-engine/issues)

A distributed, fault-tolerant, append-only log replication engine built from scratch in **Java 21** using pure Java NIO storage, the **Raft consensus algorithm**, and **gRPC + Protobuf** networking.

---

## Table of Contents

- [Why This Project Exists](#why-this-project-exists)
- [Who This Project Is For](#who-this-project-is-for)
- [Architecture Overview](#architecture-overview)
- [How It Works (In Detail)](#how-it-works-in-detail)
  - [1. Crash-Safe Segmented WAL (`storage`)](#1-crash-safe-segmented-wal-storage)
  - [2. Raft Consensus Engine (`raft`)](#2-raft-consensus-engine-raft)
  - [3. gRPC + Protobuf Transport (`transport`)](#3-grpc--protobuf-transport-transport)
  - [4. Client Log Broker (`broker`)](#4-client-log-broker-broker)
  - [End-to-End Write Lifecycle](#end-to-end-write-lifecycle)
- [Project Structure](#project-structure)
- [Quick Start & Usage](#quick-start--usage)
- [Testing & Crash-Simulation Coverage](#testing--crash-simulation-coverage)
- [Project Roadmap](#project-roadmap)
- [Documentation](#documentation)

---

## Why This Project Exists

Modern distributed infrastructure — including **Kafka (KRaft)**, **etcd**, **CockroachDB**, **TiKV**, and **Consul** — rests on a single foundational primitive: a **durable, strongly consistent, replicated append-only log**.

Building a real replicated log is deceptively subtle. Naive implementations silently lose or corrupt data under ordinary real-world failures:

- **Power loss & `kill -9` mid-write** leave torn headers, half-written payloads, or zero-filled filesystem tails on disk.
- **Silent disk bit-rot** corrupts historical bytes without raising an OS read error.
- **Concurrent process access** to the same storage directory silently overwrites segment files.
- **Network partitions & leader failovers** cause split-brain writers, stale leaders, and diverged follower suffixes that must be safely truncated before applying new history.
- **Lost election metadata** (`currentTerm` / `votedFor`) across restarts can cause a node to vote twice in the same term, violating Raft's Election Safety invariant.

**Raft Log Engine** builds every layer from first principles — with **zero runtime dependencies in the storage engine**, strict compilation (`-Xlint:all -Werror`), and deterministic fault-injection testing — so every durability, integrity, and consensus guarantee is explicit, verifiable, and easy to reason about.

---

## Who This Project Is For

- **Distributed Systems & Backend Engineers** looking for a clean, modular Java 21 reference implementation of a crash-safe segmented Write-Ahead Log paired with Raft consensus and gRPC transport.
- **Engineers & Students Learning Consensus and Storage Internals** who want to trace the full path from raw `FileChannel` bytes, `CRC32` checksums, and `fsync` barriers all the way up to Raft elections (§5.2), log reconciliation (§5.3), up-to-date vote checks (§5.4.1), and current-term commit safety (§5.4.2).
- **Java Developers Building Replicated Services** who want a lightweight, extensible foundation to plug in their own `StateMachine` (such as a replicated key-value store, distributed lock service, metadata coordinator, or event broker) without heavyweight framework magic.

---

## Architecture Overview

Raft Log Engine is organized into four cleanly layered Maven modules with a strict unidirectional dependency graph:

```mermaid
flowchart TB
    Client["Client Application"] --> Broker["broker: LogBroker"]
    Broker --> Raft["raft: RaftNode"]
    Raft <--> Transport["transport: GrpcRaftTransport & GrpcRaftServer"]
    Transport <--> Peers["Peer Raft Nodes (TCP / gRPC / Protobuf)"]
    Raft --> StateStore["raft: FileRaftStateStore (term & votedFor)"]
    Raft --> WAL["storage: SegmentedWal (WriteAheadLog)"]
    WAL --> Segments["storage: LogSegment + RecordCodec (FileChannel + CRC32 + fsync)"]
    Raft --> SM["StateMachine (Ordered Committed Apply)"]
```

| Module | Package | Runtime Dependencies | Role |
| :--- | :--- | :--- | :--- |
| **`storage`** | `com.raftlog.storage` | None (Pure Java 21 NIO) | Segmented Write-Ahead Log with binary CRC32 framing, `fsync`, O(1) offset lookup, `LOCK` file protection, suffix truncation, and crash recovery. |
| **`raft`** | `com.raftlog.raft` | `storage` | Core Raft consensus state machine: atomic hard-state store, leader election, log replication, conflict truncation, §5.4.2 commit rule, and ordered state machine apply. |
| **`transport`** | `com.raftlog.transport` | `raft`, gRPC, Protobuf | Non-blocking gRPC + Protobuf peer-to-peer RPC client and server for `RequestVote` and `AppendEntries`. |
| **`broker`** | `com.raftlog.broker` | `raft` | Client-facing append/read facade enforcing committed-only visibility (`highWatermark`) and returning leader hints on non-leader nodes. |

---

## How It Works (In Detail)

### 1. Crash-Safe Segmented WAL (`storage`)

The `storage` module implements an append-only, strictly 1-based contiguous log (`1, 2, 3, ...`; `0` is the empty-log sentinel) backed directly by Java NIO `FileChannel`.

#### Binary Record Wire Format (Big-Endian)
Every log entry is encoded deterministically by `RecordCodec` with **24 bytes of fixed overhead** and a 16 MiB payload cap (guarding against OOM on corrupted length fields):

```text
Offset   0               4               8               16              24
        +---------------+---------------+---------------+---------------+-------------------+
        | length (4 B)  |  crc32 (4 B)  |   term (8 B)  |  index (8 B)  |  payload (N B)    |
        +---------------+---------------+---------------+---------------+-------------------+
        |<------- 8-byte prefix ------->|<----------------- length bytes ------------------>|
                                         |<------------- covered by CRC32 ----------------->|
```

- **Zero-copy CRC32 verification:** `CRC32` covers `[term][index][payload]` directly over a `ByteBuffer` slice. Every single read and recovery scan re-verifies the checksum.
- **Empty payloads allowed:** 0-byte payloads are explicitly valid (used for Raft leader no-op entries).

#### Segmented Disk Layout & Indexing
Rather than growing one unbounded file forever, `SegmentedWal` splits data into fixed-cap segment files (default **64 MiB**, configurable for tests):

```text
data/node-1/wal/
├── LOCK                         # Exclusive FileLock preventing concurrent double-open corruption
├── 00000000000000000001.wal     # Sealed segment: indices [1 .. 4200]
├── 00000000000000004201.wal     # Sealed segment: indices [4201 .. 8510]
└── 00000000000000008511.wal     # Active segment: appends go here
```

- **Fast Lookups:** `SegmentedWal` binary-searches open segments in **O(log S)** by `baseIndex`, and each `LogSegment` maintains a dense primitive `long[]` byte-offset table for **O(1)** single-syscall positional reads.
- **Durability Barriers:** Writes call `FileChannel.force(true)` when sync is enabled; rollover seals the old segment, creates the next segment, and `fsync`s the parent directory so new/deleted directory entries survive crashes.
- **Write-Failure Rollback:** If `write()` or `force(true)` throws an `IOException` (such as `ENOSPC`), `LogSegment` truncates any partially written bytes back to the pre-write offset.

#### Crash Recovery & Integrity Policy
On startup, `SegmentedWal.open()` acquires `LOCK`, validates that the first segment starts at `expectedFirstIndex` (default `1`) and that all segment boundaries are contiguous (`prev.lastIndex() + 1 == next.baseIndex()`), then scans every record:

- **Active (final) segment (`allowTailTruncation = true`):** Torn headers, torn payloads, zero-filled tails, invalid tail lengths, or a CRC mismatch on the *final* record reaching EOF are safely truncated back to the last valid record boundary and synced.
- **Sealed (earlier) segments & mid-log corruption:** Any corruption in a sealed segment, mid-segment CRC mismatch, missing prefix segment, or non-contiguous index **fails fast** with `CorruptedRecordException` rather than silently discarding committed history.
- **Raft Conflict Truncation:** `truncateSuffix(fromIndex)` deletes trailing segment files in reverse order (so a mid-truncation crash never leaves a middle gap), truncates the target segment, and syncs the parent directory.

---

### 2. Raft Consensus Engine (`raft`)

The `raft` module implements the core Raft consensus protocol on top of `WriteAheadLog` and a pluggable `RaftTransport`.

#### Durable Hard-State (`FileRaftStateStore`)
Before responding to any `RequestVote` or advancing its term, a node must durably persist `(currentTerm, votedFor)`. `FileRaftStateStore` writes a CRC32-protected binary record (`magic "RFST"` + `crc32` + `term` + `votedFor`) to a sibling `.tmp` file, calls `fsync`, performs an `ATOMIC_MOVE` over the target file, and `fsync`s the parent directory.

#### Consensus Rules Implemented in `RaftNode`
- **Leader Election (§5.2 & §5.4.1):**
  - Nodes start as `FOLLOWER` with randomized election timeouts in `[electionTimeoutMin, electionTimeoutMax]`.
  - On timeout (or explicit `startElection()`), a node increments `currentTerm`, transitions to `CANDIDATE`, votes for itself, persists state, and broadcasts `RequestVote`.
  - A voter grants at most one vote per term (idempotent for retries from the same candidate) and only if the candidate's log is at least as up-to-date (`lastLogTerm` higher, or equal `lastLogTerm` with `lastLogIndex >= own lastLogIndex`).
  - Winning a strict majority (`clusterSize / 2 + 1`) promotes the candidate to `LEADER`.
- **Term Authority & Step-Down:** Any incoming RPC or response with `term > currentTerm` immediately converts a node back to `FOLLOWER`, updates `currentTerm`, clears `votedFor`, fails pending client proposals with `NotLeaderException`, and persists state.
- **Log Replication & Conflict Reconciliation (§5.3):**
  - The leader tracks `nextIndex` and `matchIndex` per peer and sends `AppendEntries` (heartbeats or batches of unsent WAL entries).
  - Followers verify `prevLogIndex`/`prevLogTerm`, reject mismatches so the leader backtracks `nextIndex`, and truncate diverged uncommitted suffixes via `wal.truncateSuffix()` before appending leader entries.
- **Commit Safety (§5.4.2):**
  - A leader advances `commitIndex` only for entries from its **current term** once replicated to a quorum — never directly committing prior-term entries by replica count alone.
  - Committed entries are applied sequentially (`lastApplied + 1 .. commitIndex`) to the user-supplied `StateMachine`.
- **Deadlock-Free Concurrency & Testability:**
  - `RaftNode` snapshots outbound RPCs under its `ReentrantLock` and **releases the lock before invoking `RaftTransport`**, preventing lock-inversion deadlocks across synchronous or multi-threaded transports.
  - Supports both deterministic manual stepping (`startElection()`, `sendHeartbeats()`) for millisecond-fast unit tests and background timer execution (`start()`) for live clusters.

---

### 3. gRPC + Protobuf Transport (`transport`)

Defined in [transport/src/main/proto/raft.proto](transport/src/main/proto/raft.proto), `RaftService` exposes two unary RPCs:

- `RequestVote(RequestVoteRpcRequest) returns (RequestVoteRpcResponse)`
- `AppendEntries(AppendEntriesRpcRequest) returns (AppendEntriesRpcResponse)`

- **`GrpcRaftServer`:** Netty-backed gRPC server (32 MiB max inbound message size, ephemeral port `0` support) translating Protobuf frames into `RaftRpcHandler` calls.
- **`GrpcRaftTransport`:** Implements `RaftTransport` with one `ManagedChannel` and non-blocking async `RaftServiceStub` per peer, attaching per-RPC deadlines and bridging gRPC `StreamObserver` callbacks into `CompletableFuture`.

---

### 4. Client Log Broker (`broker`)

`LogBroker` wraps a `RaftNode` with clean client-facing log semantics:

- `append(byte[] payload)` — proposes a record to the leader and returns a `CompletableFuture<Long>` completing with the 1-based committed offset once replicated to a quorum; fails immediately on followers with `NotLeaderException` carrying `leaderHint()`.
- `read(long offset)` / `readRange(long fromOffset, long toOffsetInclusive)` — strictly bounded by `highWatermark()` (`commitIndex`) so clients **never observe uncommitted entries**.
- `highWatermark()` / `leaderId()` — exposes commit progress and current leader metadata.

---

### End-to-End Write Lifecycle

```mermaid
sequenceDiagram
    participant C as Client
    participant B as LogBroker (Leader)
    participant L as RaftNode (Leader)
    participant LW as SegmentedWal (Leader)
    participant F as RaftNode (Followers)
    participant FW as SegmentedWal (Followers)

    C->>B: append(payload)
    B->>L: propose(payload)
    L->>LW: append(LogEntry) + fsync
    L->>F: gRPC AppendEntries(entries, prevLog, leaderCommit)
    F->>FW: truncateSuffix (if conflict) + appendBatch + fsync
    F-->>L: AppendEntriesResponse(success=true, matchIndex)
    Note over L: Quorum reached for current-term entry -> advance commitIndex
    L->>L: StateMachine.apply(entry)
    L-->>B: CompletableFuture completes with committed offset
    B-->>C: Returns 1-based committed offset
```

---

## Project Structure

```text
raft-log-engine/
├── pom.xml                                  # Parent Maven reactor (Java 21, -Xlint:all -Werror)
├── docs/
│   ├── design.md                            # Phase 1 storage & crash-recovery design document
│   └── code-reference.md                    # Complete class, schema, and function reference
├── storage/                                 # Phase 1: Pure Java NIO segmented WAL
│   ├── pom.xml
│   └── src/
│       ├── main/java/com/raftlog/storage/   # LogEntry, RecordCodec, LogSegment, WriteAheadLog, SegmentedWal
│       └── test/java/com/raftlog/storage/   # Unit + exhaustive crash-simulation tests
├── raft/                                    # Phase 2: Raft consensus engine & durable hard-state
│   ├── pom.xml
│   └── src/
│       ├── main/java/com/raftlog/raft/      # RaftNode, FileRaftStateStore, RaftConfig, RPC records
│       └── test/java/com/raftlog/raft/      # Hard-state, election, replication, & partition tests
├── transport/                               # Phase 2: gRPC + Protobuf peer transport
│   ├── pom.xml
│   └── src/
│       ├── main/proto/raft.proto            # RaftService Protobuf schema
│       ├── main/java/com/raftlog/transport/ # GrpcRaftServer, GrpcRaftTransport
│       └── test/java/com/raftlog/transport/ # Loopback gRPC integration tests
└── broker/                                  # Phase 2: Client log broker & live cluster E2E tests
    ├── pom.xml
    └── src/
        ├── main/java/com/raftlog/broker/    # LogBroker
        └── test/java/com/raftlog/broker/    # Broker tests + live 3-node gRPC ClusterEndToEndTest
```

---

## Quick Start & Usage

### Prerequisites
- **JDK 21+**
- **Maven 3.9+**

### Build & Run All Tests
```bash
mvn test
```

Run tests for a single module:
```bash
mvn test -pl storage
mvn test -pl raft
mvn test -pl transport
mvn test -pl broker
```

### Example: Using `SegmentedWal` Directly
```java
Path walDir = Path.of("data/node-1/wal");
try (WriteAheadLog wal = SegmentedWal.open(walDir)) {
    long idx = wal.append(new LogEntry(1L, 1L, "put key=value".getBytes(StandardCharsets.UTF_8)));
    Optional<LogEntry> entry = wal.read(idx);
    List<LogEntry> range = wal.readRange(1L, wal.lastIndex());
}
```

### Example: Appending & Reading Through `LogBroker`
```java
try (LogBroker broker = new LogBroker(raftNode)) {
    long offset = broker.append("order-created:42".getBytes(StandardCharsets.UTF_8))
            .get(5, TimeUnit.SECONDS);

    // Reads only expose entries committed up to broker.highWatermark()
    Optional<LogEntry> committed = broker.read(offset);
}
```
For a full 3-node gRPC cluster bootstrap example (server startup, peer wiring, leader election, and failover), see [ClusterEndToEndTest.java](broker/src/test/java/com/raftlog/broker/ClusterEndToEndTest.java).

---

## Testing & Crash-Simulation Coverage

All **98 automated tests** across **11 test suites** compile cleanly under `-Xlint:all -Werror`:

| Module | Suites | Tests | What Is Verified |
| :--- | :---: | :---: | :--- |
| **`storage`** | 5 | **77** | Binary wire layout, defensive copies, single-bit-flip detection, segment rollover, O(1)/O(log S) reads, directory `LOCK` enforcement, write-failure rollback truncation, missing prefix detection, exhaustive byte-by-byte torn-write recovery, zero-filled tails, and a 40-cycle deterministic crash/truncate/restart chaos loop. |
| **`raft`** | 3 | **15** | Atomic `FileRaftStateStore` persistence & corruption rejection, quorum elections, vote-once-per-term, Raft §5.4.1 log up-to-date check, leader step-down, log conflict suffix truncation, network partition healing, and Raft §5.4.2 current-term commit safety. |
| **`transport`** | 1 | **2** | Live loopback gRPC `RequestVote` and `AppendEntries` round-trip (empty no-op and full 0–255 binary payloads) and unreachable/unknown peer failure handling. |
| **`broker`** | 2 | **4** | Committed-only `highWatermark` read isolation, follower `NotLeaderException` with leader hint, failover history preservation, and a live 3-node TCP gRPC cluster test (`ClusterEndToEndTest`) verifying automatic election, replication, leader kill, and failover. |

---

## Project Roadmap

- **Phase 1 — Crash-Safe Segmented WAL (`storage`):** *Complete*
  - Binary CRC32 codec, single-file `LogSegment`, multi-segment `SegmentedWal` with rollover & `LOCK` file, write-failure rollback, missing prefix validation, and exhaustive crash-simulation test suite.
- **Phase 2 — Multi-Node Raft Consensus, Transport & Broker (`raft`, `transport`, `broker`):** *Complete*
  - Atomic hard-state store, leader election, log replication & conflict truncation, gRPC + Protobuf transport, `LogBroker` client API, and live 3-node gRPC cluster E2E tests.
  - Remaining Phase 1–2 hardening & performance items are tracked in [GitHub Issues](https://github.com/devanupriyj-code/raft-log-engine/issues).
- **Phase 3 — Production Hardening, Compaction & Operations:** *Planned*
  - Log compaction & snapshots (`truncatePrefix`, `SnapshotStore`, `InstallSnapshot` RPC).
  - Deterministic chaos testing module (`chaos`).
  - JMH / JFR benchmarks & group-commit batching (`bench`).
  - Executable cluster server, Docker Compose 3-node setup, and GitHub Actions CI.

---

## Documentation

- [Phase 1 Design Document](docs/design.md) — WAL binary framing, segment rollover, and crash-recovery invariants.
- [Complete Code & Function Reference](docs/code-reference.md) — Exhaustive reference of every module, class, record, Protobuf schema, and function.
