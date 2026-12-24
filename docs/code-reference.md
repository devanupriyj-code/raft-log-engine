# Raft Log Engine — Complete Code & Function Reference

This document provides a comprehensive reference for every module, class, record, interface, enum, Protobuf schema, and function (both public API and internal helpers) in **Raft Log Engine**.

---

## Table of Contents

1. [Architecture & Module Overview](#1-architecture--module-overview)
2. [Module: `storage` (`com.raftlog.storage`)](#2-module-storage-comraftlogstorage)
   - [`CorruptedRecordException`](#corruptedrecordexception)
   - [`LogEntry`](#logentry)
   - [`RecordCodec`](#recordcodec)
   - [`LogSegment`](#logsegment)
   - [`WriteAheadLog`](#writeaheadlog)
   - [`SegmentedWal`](#segmentedwal)
3. [Module: `raft` (`com.raftlog.raft`)](#3-module-raft-comraftlograft)
   - [`RaftRole`](#raftrole)
   - [`RaftState`](#raftstate)
   - [`RaftStateStore`](#raftstatestore)
   - [`FileRaftStateStore`](#fileraftstatestore)
   - [`PeerAddress`](#peeraddress)
   - [`RaftConfig`](#raftconfig)
   - [`NotLeaderException`](#notleaderexception)
   - [RPC Records (`RequestVote*`, `AppendEntries*`)](#rpc-records)
   - [Interfaces (`RaftRpcHandler`, `RaftTransport`, `StateMachine`)](#raft-interfaces)
   - [`RaftNode`](#raftnode)
4. [Module: `transport` (`com.raftlog.transport`)](#4-module-transport-comraftlogtransport)
   - [`raft.proto`](#raftproto)
   - [`GrpcRaftServer`](#grpcraftserver)
   - [`GrpcRaftTransport`](#grpcrafttransport)
5. [Module: `broker` (`com.raftlog.broker`)](#5-module-broker-comraftlogbroker)
   - [`LogBroker`](#logbroker)
6. [Test Suite Index](#6-test-suite-index)

---

## 1. Architecture & Module Overview

```mermaid
flowchart LR
    B["broker (LogBroker)"] --> R["raft (RaftNode, FileRaftStateStore)"]
    T["transport (GrpcRaftServer, GrpcRaftTransport)"] --> R
    R --> S["storage (SegmentedWal, LogSegment, RecordCodec)"]
```

| Module | Package | Runtime Dependencies | Responsibility |
| :--- | :--- | :--- | :--- |
| `storage` | `com.raftlog.storage` | None (Pure Java 21 NIO) | Crash-safe segmented Write-Ahead Log with CRC32 framing, `fsync`, O(1) segment index, and torn-tail recovery. |
| `raft` | `com.raftlog.raft` | `storage` | Core Raft consensus engine: durable hard-state, leader election, log replication, conflict truncation, §5.4.2 commit safety, and state machine apply loop. |
| `transport` | `com.raftlog.transport` | `raft`, gRPC, Protobuf | Non-blocking gRPC + Protobuf peer-to-peer transport implementing `RaftTransport` and hosting `RaftService`. |
| `broker` | `com.raftlog.broker` | `raft` | Client-facing append/read API exposing only committed records up to `highWatermark()` and leader hints. |

---

## 2. Module: `storage` (`com.raftlog.storage`)

### `CorruptedRecordException`
**File:** `storage/src/main/java/com/raftlog/storage/CorruptedRecordException.java`
Unchecked exception thrown when a persisted WAL frame cannot be decoded or violates Raft log invariants.

#### Nested Enum: `CorruptedRecordException.Reason`
| Constant | Meaning |
| :--- | :--- |
| `TRUNCATED_HEADER` | Fewer than 8 bytes remained when reading the `[length][crc32]` prefix. |
| `INVALID_LENGTH` | Declared body length was `< 16` or `> 16 + 16 MiB`. |
| `TRUNCATED_BODY` | Fewer bytes remained than declared by the `length` prefix. |
| `CRC_MISMATCH` | Computed CRC32 over `[term][index][payload]` did not match the stored checksum. |
| `INVALID_METADATA` | Decoded `term < 0`, `index < 1`, or non-contiguous log/segment index. |

#### Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `CorruptedRecordException(Reason reason, String message)` | `public` | Constructs the exception with a non-null `reason` and diagnostic `message`. |
| `Reason reason()` | `public` | Returns the structured `Reason` classifying the corruption. |

---

### `LogEntry`
**File:** `storage/src/main/java/com/raftlog/storage/LogEntry.java`
Immutable Java `record(long term, long index, byte[] payload)` representing a single Raft log entry. Defensively copies `payload` on construction and read, and overrides equality/hashCode for byte-array value semantics.

#### Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `LogEntry(long term, long index, byte[] payload)` | `public` | Compact constructor. Validates `term >= 0`, `index >= 1`, `payload != null`, and clones `payload`. |
| `long term()` | `public` | Returns the Raft election term (`>= 0`). |
| `long index()` | `public` | Returns the 1-based Raft log index (`>= 1`). |
| `byte[] payload()` | `public` | Returns a defensive clone of the opaque command bytes (empty array is valid for Raft no-ops). |
| `int payloadLength()` | `public` | Returns `payload.length` without allocating a defensive copy. |
| `byte[] payloadUnsafe()` | package-private | Direct reference to internal `payload` array for zero-copy internal encoding in `RecordCodec`. Callers must never mutate it. |
| `boolean equals(Object o)` | `public` | Value equality comparing `term`, `index`, and `Arrays.equals(payload, other.payload)`. |
| `int hashCode()` | `public` | Value hash combining `Long.hashCode(term)`, `Long.hashCode(index)`, and `Arrays.hashCode(payload)`. |
| `String toString()` | `public` | Concise diagnostic representation (`LogEntry[term=..., index=..., payloadBytes=...]`). |

---

### `RecordCodec`
**File:** `storage/src/main/java/com/raftlog/storage/RecordCodec.java`
Stateless utility implementing the Big-Endian binary WAL record wire format:

```text
| length (4 B) | crc32 (4 B) | term (8 B) | index (8 B) | payload (N B) |
|<----- 8-byte prefix ------>|<--------- length bytes (CRC32) --------->|
```

#### Constants
- `PREFIX_SIZE = 8` (`length` + `crc32`)
- `METADATA_SIZE = 16` (`term` + `index`)
- `FIXED_OVERHEAD = 24` (`PREFIX_SIZE + METADATA_SIZE`)
- `MAX_PAYLOAD_BYTES = 16 * 1024 * 1024` (16 MiB OOM guard)
- `MAX_BODY_LENGTH = 16 + MAX_PAYLOAD_BYTES`

#### Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `int encodedSize(LogEntry entry)` | `public static` | Validates non-null entry and payload size `<= MAX_PAYLOAD_BYTES`; returns `24 + entry.payloadLength()`. |
| `ByteBuffer encode(LogEntry entry)` | `public static` | Allocates a Big-Endian `ByteBuffer`, encodes `entry` via `encodeInto`, flips it, and returns it ready to read/write to a channel. |
| `void encodeInto(LogEntry entry, ByteBuffer destination)` | `public static` | Writes the Big-Endian frame into `destination` (independent of `destination.order()`), computes CRC32 over `[term][index][payload]`, writes prefix, and advances `destination.position()`. Throws `IllegalArgumentException` if buffer has insufficient remaining bytes. |
| `int validateBodyLength(int bodyLength)` | `public static` | Checks `METADATA_SIZE <= bodyLength <= MAX_BODY_LENGTH` before allocation; throws `CorruptedRecordException(INVALID_LENGTH)` otherwise. |
| `LogEntry decode(ByteBuffer source)` | `public static` | Decodes one Big-Endian frame from `source.position()`, verifying prefix size, body length, remaining bytes, CRC32, and `term >= 0 && index >= 1`. Advances `source.position()` only on success; leaves it unchanged on `CorruptedRecordException`. |
| `void validatePayloadLength(int payloadLength)` | `private static` | Throws `IllegalArgumentException` if `payloadLength > MAX_PAYLOAD_BYTES`. |
| `int computeCrc32(ByteBuffer buffer, int offset, int length)` | `private static` | Computes lower 32 bits of `java.util.zip.CRC32` over `buffer.slice(offset, length)` with zero extra copying. |

---

### `LogSegment`
**File:** `storage/src/main/java/com/raftlog/storage/LogSegment.java`
Single append-only `.wal` file backed by `FileChannel` with an in-memory dense `long[]` byte-offset array for single-syscall O(1) reads. Not thread-safe on its own; synchronized externally by `SegmentedWal`.

#### Constants
- `FILE_EXTENSION = ".wal"`
- `INITIAL_OFFSET_CAPACITY = 1024`

#### Public API Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `String fileName(long baseIndex)` | `public static` | Formats canonical 20-digit zero-padded filename (`%020d.wal`) so lexicographical sort equals index order. Requires `baseIndex >= 1`. |
| `long parseBaseIndex(Path path)` | `public static` | Validates and parses a 20-digit `.wal` segment filename back into its 1-based `baseIndex`. Throws `IllegalArgumentException` on malformed names. |
| `LogSegment open(Path path, long baseIndex, boolean allowTailTruncation)` | `public static` | Opens or creates a segment file, runs `recover(allowTailTruncation)` to validate records and rebuild the offset index, and seals the segment if `allowTailTruncation == false`. Closes channel on startup failure. |
| `long append(LogEntry entry, boolean sync)` | `public` | Validates open/writable state and `entry.index() == nextIndex()`, encodes frame, writes positionally via `writeFully`, calls `channel.force(true)` if `sync`, records offset, and updates `writePosition` and `lastTerm`. |
| `void appendBatch(List<LogEntry> entries, boolean sync)` | `public` | Atomically validates all entries upfront (non-null, contiguous, total size `<= 2 GiB`), encodes into a single `ByteBuffer`, writes in one pass, optionally calls `channel.force(true)`, and updates offsets and `lastTerm`. |
| `Optional<LogEntry> read(long index)` | `public` | O(1) lookup via `offsets[index - baseIndex]`. Performs a single positional read, decodes and verifies CRC32 via `RecordCodec.decode`, and checks `entry.index() == index`. Returns `Optional.empty()` if out of segment bounds. |
| `List<LogEntry> readRange(long fromIndex, long toIndexInclusive)` | `public` | Returns all entries within `[fromIndex, toIndexInclusive]` intersecting this segment. Requires `fromIndex >= 1`. |
| `void truncateFrom(long fromIndex)` | `public` | Raft conflict suffix truncation: truncates file at `offsets[fromIndex - baseIndex]` via `channel.truncate` + `channel.force(true)`, updates `entryCount`/`writePosition`, unseals segment, and refreshes `lastTerm`. No-op if `fromIndex > lastIndex()`. |
| `void sync()` | `public` | Calls `channel.force(true)` to flush data and file metadata to durable storage. |
| `void seal()` | `public` | Calls `channel.force(true)` and marks segment read-only (`sealed = true`). |
| `Path path()` | `public` | Returns the segment file `Path`. |
| `long baseIndex()` | `public` | Returns the 1-based index of the first entry in this segment. |
| `long lastIndex()` | `public` | Returns `baseIndex + entryCount - 1` (`baseIndex - 1` when empty). |
| `long nextIndex()` | `public` | Returns `baseIndex + entryCount` (next contiguous index expected). |
| `long lastTerm()` | `public` | Returns the Raft term of the last entry, or `0` if empty. |
| `int entryCount()` | `public` | Returns the number of valid entries in this segment. |
| `boolean isEmpty()` | `public` | Returns `entryCount == 0`. |
| `boolean isSealed()` | `public` | Returns whether the segment is sealed against appends. |
| `long sizeBytes()` | `public` | Returns current valid byte length (`writePosition`). |
| `long recoveredTruncatedBytes()` | `public` | Returns the count of trailing torn/corrupt bytes truncated during `open()`. |
| `void close()` | `public` | Idempotently closes the underlying `FileChannel`. |

#### Internal Helper Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `void recover(boolean allowTailTruncation)` | `private` | Scans the file sequentially from offset `0`, verifying headers, lengths, CRC32, and contiguous indices. Truncates torn headers/bodies, invalid tail lengths, or final-frame CRC mismatches when `allowTailTruncation == true`; fails fast on sealed-segment corruption, mid-segment CRC mismatches, or index gaps. |
| `void truncateTailOrThrow(boolean allowTailTruncation, long validOffset, long originalFileSize, CorruptedRecordException cause)` | `private` | Either rethrows `cause` (when sealed) or truncates the channel to `validOffset`, calls `force(true)`, and records `recoveredTruncatedBytes`. |
| `void recordOffset(long offset)` | `private` | Appends `offset` to `offsets[]`, doubling array capacity when full. |
| `void ensureOpen()` | `private` | Throws `IllegalStateException` if `closed`. |
| `void ensureWritable()` | `private` | Throws `IllegalStateException` if `sealed`. |
| `void writeFully(FileChannel channel, ByteBuffer buffer, long position)` | `private static` | Positional write loop ensuring all remaining bytes in `buffer` are written (guards against short writes). |
| `int readFully(FileChannel channel, ByteBuffer buffer, long position)` | `private static` | Positional read loop filling `buffer` until full or EOF, returning total bytes read. |

---

### `WriteAheadLog`
**File:** `storage/src/main/java/com/raftlog/storage/WriteAheadLog.java`
Public storage interface implemented by `SegmentedWal` and consumed by `RaftNode`. Extends `AutoCloseable`.

#### Functions
| Function | Description |
| :--- | :--- |
| `long append(LogEntry entry) throws IOException` | Persists a single contiguous entry and returns its 1-based index. |
| `void appendBatch(List<LogEntry> entries) throws IOException` | Atomically validates and persists a contiguous batch of entries. |
| `Optional<LogEntry> read(long index) throws IOException` | Reads and verifies the entry at `index`, or returns `Optional.empty()`. |
| `List<LogEntry> readRange(long fromIndex, long toIndexInclusive) throws IOException` | Reads all present entries in `[fromIndex, toIndexInclusive]`. |
| `void truncateSuffix(long fromIndex) throws IOException` | Durably removes all entries with index `>= fromIndex`. |
| `long firstIndex()` | Returns the first available 1-based log index, or `0` if empty. |
| `long lastIndex()` | Returns the last persisted 1-based log index, or `0` if empty. |
| `long lastTerm()` | Returns the Raft term of the last persisted entry, or `0` if empty. |
| `void close() throws IOException` | Releases all underlying file handles cleanly. |

---

### `SegmentedWal`
**File:** `storage/src/main/java/com/raftlog/storage/SegmentedWal.java`
Thread-safe multi-segment `WriteAheadLog` implementation using a `ReentrantReadWriteLock`, automatic segment rollover, directory `fsync`, and $O(\log S)$ binary search across segments.

#### Constants
- `DEFAULT_MAX_SEGMENT_SIZE_BYTES = 64L * 1024 * 1024` (64 MiB)

#### Public API Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `SegmentedWal open(Path directory)` | `public static` | Opens/creates WAL with 64 MiB segment cap and `syncOnAppend = true`. |
| `SegmentedWal open(Path directory, long maxSegmentSizeBytes)` | `public static` | Opens/creates WAL with custom segment cap and `syncOnAppend = true`. |
| `SegmentedWal open(Path directory, long maxSegmentSizeBytes, boolean syncOnAppend)` | `public static` | Discovers all `*.wal` files sorted by `baseIndex`, opens sealed segments strictly (`allowTailTruncation = false`) and the final segment with torn-tail recovery (`true`), validates contiguous segment boundaries, and creates segment `1` if directory is empty. |
| `long append(LogEntry entry)` | `public` | Acquires write lock, validates contiguous index, triggers rollover if needed, and appends entry to the active segment. |
| `void appendBatch(List<LogEntry> entries)` | `public` | Acquires write lock, validates the entire batch upfront, chunks entries across segment size boundaries, defers intermediate `fsync`s to `seal()` on rollover, and syncs the final chunk. |
| `Optional<LogEntry> read(long index)` | `public` | Acquires read lock, binary-searches for the containing segment ($O(\log S)$), and reads the entry ($O(1)$). |
| `List<LogEntry> readRange(long fromIndex, long toIndexInclusive)` | `public` | Acquires read lock, locates start/end segments via binary search, and aggregates entries across all spanned segments. |
| `void truncateSuffix(long fromIndex)` | `public` | Acquires write lock, deletes trailing segments in reverse order (preventing mid-crash gaps), truncates the target segment when truncating mid-segment or at index `1`, and syncs the parent directory. |
| `long firstIndex()` | `public` | Under read lock, returns `0` if empty, otherwise `segments.getFirst().baseIndex()`. |
| `long lastIndex()` | `public` | Under read lock, returns `0` if empty, otherwise `activeSegmentLocked().lastIndex()`. |
| `long lastTerm()` | `public` | Under read lock, returns `active.lastTerm()`, falling back to the previous segment's `lastTerm()` if the trailing segment is empty after a rollover crash, or `0` if empty. |
| `void sync()` | `public` | Acquires write lock and calls `activeSegmentLocked().sync()`. |
| `Path directory()` | `public` | Returns the WAL directory path. |
| `int segmentCount()` | `public` | Under read lock, returns the number of currently open segments. |
| `long recoveredTruncatedBytes()` | `public` | Returns torn tail bytes truncated from the final segment during `open()`. |
| `void close()` | `public` | Under write lock, idempotently closes all segments, preserving any `IOException`s via `addSuppressed`. |

#### Internal Helper Functions & Types
| Function / Type | Visibility | Description |
| :--- | :--- | :--- |
| `LogSegment maybeRollOverLocked(int nextFrameSize)` | `private` | Rolls over when active segment is sealed or non-empty and adding `nextFrameSize` exceeds `maxSegmentSizeBytes`: seals active segment, creates new segment at `nextIndex`, syncs directory, and appends to `segments`. |
| `LogSegment activeSegmentLocked()` | `private` | Returns `segments.getLast()`. |
| `boolean isEmptyLocked()` | `private` | Returns `true` iff there is a single empty segment. |
| `long firstIndexLocked()` / `lastIndexLocked()` / `nextIndexLocked()` | `private` | Lock-held index boundary helpers. |
| `int findSegmentIndexLocked(long index)` | `private` | $O(\log S)$ binary search returning the index of the segment with the largest `baseIndex <= index`, or `-1`. |
| `void ensureOpen()` | `private` | Throws `IllegalStateException` if `closed`. |
| `List<SegmentFile> discoverSegmentFiles(Path directory)` | `private static` | Lists regular `*.wal` files in `directory`, parses each `baseIndex` via `LogSegment.parseBaseIndex`, and sorts ascending. |
| `void syncDirectory(Path directory)` | `private static` | Opens directory `FileChannel` and calls `force(true)` (gracefully ignores unsupported platforms). |
| `void closeAllSuppressing(List<LogSegment> segments, Throwable primary)` | `private static` | Cleanup helper closing partially opened segments if `open()` fails. |
| `record SegmentFile(Path path, long baseIndex)` | `private` | Internal pair used during startup discovery sorting. |

---

## 3. Module: `raft` (`com.raftlog.raft`)

### `RaftRole`
**File:** `raft/src/main/java/com/raftlog/raft/RaftRole.java`
Enum representing a node's consensus role: `FOLLOWER`, `CANDIDATE`, `LEADER`.

---

### `RaftState`
**File:** `raft/src/main/java/com/raftlog/raft/RaftState.java`
Immutable `record(long currentTerm, Optional<String> votedFor)` holding durable Raft hard-state.

- **Constant:** `INITIAL = new RaftState(0L, Optional.empty())`
- **Compact Constructor:** Validates `currentTerm >= 0`, `votedFor != null`, and non-blank candidate ID when present.
- **Accessors:** `currentTerm()`, `votedFor()`.

---

### `RaftStateStore`
**File:** `raft/src/main/java/com/raftlog/raft/RaftStateStore.java`
Interface (`extends AutoCloseable`) for durable Raft hard-state persistence:
- `RaftState load() throws IOException` — loads persisted state (or `RaftState.INITIAL`).
- `void save(RaftState state) throws IOException` — atomically and durably saves state.
- `void close() throws IOException` — releases resources.

---

### `FileRaftStateStore`
**File:** `raft/src/main/java/com/raftlog/raft/FileRaftStateStore.java`
Crash-safe file-backed `RaftStateStore` using write-to-`.tmp` → `fsync` → `ATOMIC_MOVE` → parent directory `fsync`.

**On-Disk Binary Format (Big-Endian):**
```text
| magic: 0x52465354 ("RFST") (4 B) | crc32 (4 B) | currentTerm (8 B) | votedForLen (4 B) | votedFor UTF-8 (N B) |
```

#### Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `FileRaftStateStore open(Path filePath)` | `public static` | Creates a store bound to `filePath` (requires non-null). |
| `RaftState load()` | `public synchronized` | Returns `RaftState.INITIAL` if file does not exist; otherwise reads and validates length, magic header, CRC32 checksum, and payload fields, throwing `IOException` on corruption. |
| `void save(RaftState state)` | `public synchronized` | Creates parent directories if needed, encodes binary frame with CRC32, writes and `force(true)`s a sibling `.tmp` file, atomically renames over `filePath`, and syncs parent directory. |
| `void close()` | `public synchronized` | Marks store closed. |
| `void ensureOpen()` | `private` | Throws `IllegalStateException` if closed. |
| `int computeCrc32(byte[] data, int offset, int length)` | `private static` | Computes CRC32 over `[currentTerm][votedForLen][votedFor bytes]`. |
| `void syncDirectory(Path dir)` | `private static` | Calls `FileChannel.force(true)` on the parent directory. |

---

### `PeerAddress`
**File:** `raft/src/main/java/com/raftlog/raft/PeerAddress.java`
Immutable `record(String nodeId, String host, int port)` describing a peer's TCP endpoint.
- **Compact Constructor:** Validates non-blank `nodeId` and `host`, and `1 <= port <= 65535`.

---

### `RaftConfig`
**File:** `raft/src/main/java/com/raftlog/raft/RaftConfig.java`
Immutable `record(String nodeId, List<String> peerIds, Duration electionTimeoutMin, Duration electionTimeoutMax, Duration heartbeatInterval)`.

#### Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `RaftConfig(...)` | `public` | Compact constructor. Defensively copies `peerIds`, ensures no null/blank/self IDs, and verifies positive timeouts with `electionTimeoutMax >= electionTimeoutMin`. |
| `int clusterSize()` | `public` | Returns `1 + peerIds.size()`. |
| `int quorumSize()` | `public` | Returns `(clusterSize() / 2) + 1` (strict majority). |

---

### `NotLeaderException`
**File:** `raft/src/main/java/com/raftlog/raft/NotLeaderException.java`
Unchecked exception thrown when a write/proposal targets a non-leader node.

#### Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `NotLeaderException(Optional<String> leaderHint)` | `public` | Constructs the exception with an optional last-known leader ID. |
| `Optional<String> leaderHint()` | `public` | Returns the ID of the last known leader, if any. |
| `String buildMessage(Optional<String> hint)` | `private static` | Formats a human-readable error message with or without the leader hint. |

---

### RPC Records
All RPC records live in `com.raftlog.raft` and validate invariants in their compact constructors:

| Record | File | Fields & Invariants |
| :--- | :--- | :--- |
| `RequestVoteRequest` | `RequestVoteRequest.java` | `(long term, String candidateId, long lastLogIndex, long lastLogTerm)` — `term >= 0`, non-blank `candidateId`, `lastLogIndex >= 0`, `lastLogTerm >= 0`. |
| `RequestVoteResponse` | `RequestVoteResponse.java` | `(long term, boolean voteGranted)` — `term >= 0`. |
| `AppendEntriesRequest` | `AppendEntriesRequest.java` | `(long term, String leaderId, long prevLogIndex, long prevLogTerm, List<LogEntry> entries, long leaderCommit)` — defensively copies `entries = List.copyOf(entries)`, validates non-negative indices/terms and non-blank `leaderId`. |
| `AppendEntriesResponse` | `AppendEntriesResponse.java` | `(long term, boolean success, long matchIndex)` — `term >= 0`, `matchIndex >= 0`. |

---

### Raft Interfaces
| Interface | File | Methods |
| :--- | :--- | :--- |
| `RaftRpcHandler` | `RaftRpcHandler.java` | `RequestVoteResponse handleRequestVote(RequestVoteRequest request)`, `AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request)`. |
| `RaftTransport` | `RaftTransport.java` | Extends `AutoCloseable`. `CompletableFuture<RequestVoteResponse> sendRequestVote(String peerId, RequestVoteRequest request)`, `CompletableFuture<AppendEntriesResponse> sendAppendEntries(String peerId, AppendEntriesRequest request)`, `void close() throws IOException`. |
| `StateMachine` | `StateMachine.java` | `@FunctionalInterface`: `void apply(LogEntry entry)` — invoked strictly in ascending index order as entries commit. |

---

### `RaftNode`
**File:** `raft/src/main/java/com/raftlog/raft/RaftNode.java`
Core Raft consensus state machine implementing `RaftRpcHandler` and `AutoCloseable`. Uses a `ReentrantLock` for internal state transitions and **releases the lock before issuing outbound RPCs** so synchronous or multi-threaded transports never deadlock.

#### Public API Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `RaftNode(RaftConfig, WriteAheadLog, RaftStateStore, RaftTransport, StateMachine)` | `public` | Loads persisted `currentTerm` and `votedFor` from `stateStore`, initializes node as `FOLLOWER`, and sets initial randomized election deadline. |
| `void start()` | `public` | Starts a single daemon `ScheduledExecutorService` (`raft-timer-<nodeId>`) driving live election timeouts and leader heartbeats. Idempotent. |
| `void startElection()` | `public` | Increments `currentTerm`, becomes `CANDIDATE`, votes for self, fails pending proposals, persists hard-state, resets election deadline, immediately becomes leader if single-node cluster, otherwise broadcasts `RequestVote` to all peers. |
| `void sendHeartbeats()` | `public` | If currently `LEADER`, snapshots per-peer `AppendEntriesRequest` (with `prevLogIndex`, `prevLogTerm`, unsent WAL entries, and `commitIndex`) and dispatches them asynchronously to all peers. |
| `CompletableFuture<Long> propose(byte[] payload)` | `public` | On `LEADER`: appends a new `LogEntry(currentTerm, wal.lastIndex() + 1, payload)` to `wal`, registers a pending future, commits immediately if single-node quorum, and returns the future. On non-leader: returns failed future with `NotLeaderException(leaderId)`. |
| `RequestVoteResponse handleRequestVote(RequestVoteRequest request)` | `public` | Rejects `term < currentTerm`; steps down on `term > currentTerm`; grants vote iff `votedFor` is empty or matches `candidateId` AND candidate's log is at least as up-to-date (Raft §5.4.1). Persists vote before returning. |
| `AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request)` | `public` | Rejects `term < currentTerm`; steps down on `term > currentTerm`; records `leaderId` and resets election timer; verifies `prevLogIndex`/`prevLogTerm` (returning conflict hint on mismatch); truncates conflicting suffix via `wal.truncateSuffix()` and appends new entries; advances `commitIndex` and applies committed entries. |
| `Optional<LogEntry> readCommitted(long index)` | `public` | Returns the WAL entry at `index` only if `1 <= index <= commitIndex`, otherwise `Optional.empty()`. |
| `List<LogEntry> readCommittedRange(long fromIndex, long toIndexInclusive)` | `public` | Returns committed WAL entries in `[fromIndex, min(toIndexInclusive, commitIndex)]`. Requires `fromIndex >= 1`. |
| `String nodeId()` | `public` | Returns this node's configured ID. |
| `RaftRole role()` | `public` | Returns current role (`FOLLOWER`, `CANDIDATE`, or `LEADER`). |
| `long currentTerm()` | `public` | Returns current Raft term. |
| `Optional<String> votedFor()` | `public` | Returns candidate ID voted for in the current term, if any. |
| `Optional<String> leaderId()` | `public` | Returns current known leader ID, if any. |
| `long commitIndex()` | `public` | Returns highest log index known to be committed. |
| `long lastApplied()` | `public` | Returns highest log index applied to `stateMachine`. |
| `void close()` | `public` | Idempotently shuts down scheduler, fails pending proposals, and closes `transport`, `stateStore`, and `wal`. |

#### Internal Helper Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `void onTimerTick()` | `private` | Periodic timer callback: triggers `sendHeartbeats()` for leaders or `startElection()` when `System.nanoTime() >= electionDeadlineNanos`. |
| `void handleRequestVoteResponse(long electionTerm, RequestVoteResponse response, AtomicInteger votesGranted)` | `private` | Steps down on higher term; ignores stale-term/non-candidate responses; transitions to `LEADER` once `votesGranted >= quorumSize()`. |
| `void handleAppendEntriesResponse(String peerId, long sentTerm, AppendEntriesResponse response)` | `private` | Steps down on higher term; on success advances `matchIndex`/`nextIndex` and calls `advanceCommitIndexLocked()`; on failure backtracks `nextIndex` using `min(currentNext - 1, response.matchIndex() + 1)`. |
| `void becomeLeaderLocked()` | `private` | Sets role to `LEADER`, `leaderId` to self, and initializes `nextIndex[peer] = wal.lastIndex() + 1` and `matchIndex[peer] = 0`. |
| `void stepDownToFollowerLocked(long newTerm, Optional<String> newLeaderId)` | `private` | Updates `currentTerm`, clears `votedFor`, sets `FOLLOWER`, fails pending proposals, persists state, and resets election deadline. |
| `void advanceCommitIndexLocked()` | `private` | Scans descending from `wal.lastIndex()` down to `commitIndex + 1`; enforces **Raft §5.4.2** (entry must have `term == currentTerm`) and advances `commitIndex` once replicated to `>= quorumSize()`, then applies and completes proposals. |
| `void applyCommittedEntriesLocked()` | `private` | Applies entries `(lastApplied + 1) .. commitIndex` sequentially to `stateMachine`. |
| `void completePendingProposalsLocked()` | `private` | Completes all `pendingProposals` with index `<= commitIndex`. |
| `void failPendingProposalsLocked()` | `private` | Fails all pending proposal futures with `NotLeaderException(leaderId)` and clears map. |
| `boolean isCandidateLogUpToDateLocked(long candidateLastTerm, long candidateLastIndex)` | `private` | Raft §5.4.1 comparison: higher last term wins; on tie, greater or equal last index wins. |
| `void persistStateLocked()` | `private` | Persists `(currentTerm, votedFor)` to `stateStore`, wrapping `IOException` in `UncheckedIOException`. |
| `void resetElectionDeadlineLocked()` | `private` | Picks a uniform random deadline in `[electionTimeoutMin, electionTimeoutMax]`. |
| `long readTermAtLocked(long index)` | `private` | Returns `0` for index `0`, otherwise reads entry term from `wal`. |
| `readUnchecked` / `readRangeUnchecked` / `appendBatchUnchecked` / `truncateSuffixUnchecked` | `private` | WAL delegates wrapping `IOException` into `UncheckedIOException` for RPC handlers. |
| `void ensureOpen()` | `private` | Throws `IllegalStateException` if `closed`. |
| `IOException closeQuietly(AutoCloseable resource, IOException existing)` | `private static` | Closes a resource while aggregating suppressed `IOException`s. |

---

## 4. Module: `transport` (`com.raftlog.transport`)

### `raft.proto`
**File:** `transport/src/main/proto/raft.proto`
Protobuf v3 schema generating classes into `com.raftlog.transport.proto`.

- **Service `RaftService`:**
  - `rpc RequestVote (RequestVoteRpcRequest) returns (RequestVoteRpcResponse)`
  - `rpc AppendEntries (AppendEntriesRpcRequest) returns (AppendEntriesRpcResponse)`
- **Messages:**
  - `LogEntryProto`: `int64 term = 1`, `int64 index = 2`, `bytes payload = 3`
  - `RequestVoteRpcRequest`: `int64 term = 1`, `string candidate_id = 2`, `int64 last_log_index = 3`, `int64 last_log_term = 4`
  - `RequestVoteRpcResponse`: `int64 term = 1`, `bool vote_granted = 2`
  - `AppendEntriesRpcRequest`: `int64 term = 1`, `string leader_id = 2`, `int64 prev_log_index = 3`, `int64 prev_log_term = 4`, `repeated LogEntryProto entries = 5`, `int64 leader_commit = 6`
  - `AppendEntriesRpcResponse`: `int64 term = 1`, `bool success = 2`, `int64 match_index = 3`

---

### `GrpcRaftServer`
**File:** `transport/src/main/java/com/raftlog/transport/GrpcRaftServer.java`
Hosts the gRPC `RaftService` endpoint (max inbound message size 32 MiB) and bridges Protobuf requests to `RaftRpcHandler`.

#### Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `GrpcRaftServer start(int port, RaftRpcHandler handler)` | `public static` | Validates `handler != null` and `0 <= port <= 65535` (`0` allocates an ephemeral port), builds and starts a Netty-backed gRPC `Server`. |
| `int port()` | `public` | Returns the bound TCP port (`server.getPort()`). |
| `void close()` | `public` | Idempotently shuts down the gRPC server, awaiting termination for up to 2 s before calling `shutdownNow()`. |
| `RaftServiceImpl.requestVote(RequestVoteRpcRequest, StreamObserver)` | `public` (inner) | Converts proto to `RequestVoteRequest`, invokes `handler.handleRequestVote`, sends `RequestVoteRpcResponse`, or reports `Status.INTERNAL` on runtime failure. |
| `RaftServiceImpl.appendEntries(AppendEntriesRpcRequest, StreamObserver)` | `public` (inner) | Converts proto and `LogEntryProto` list to `AppendEntriesRequest`, invokes `handler.handleAppendEntries`, sends `AppendEntriesRpcResponse`, or reports `Status.INTERNAL` on runtime failure. |

---

### `GrpcRaftTransport`
**File:** `transport/src/main/java/com/raftlog/transport/GrpcRaftTransport.java`
Non-blocking `RaftTransport` implementation managing one plaintext gRPC `ManagedChannel` and async `RaftServiceStub` per peer (max inbound message size 32 MiB).

#### Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `GrpcRaftTransport(Map<String, PeerAddress> peers, Duration rpcTimeout)` | `public` | Validates positive `rpcTimeout` and opens a `ManagedChannel` + async stub for every configured peer. |
| `CompletableFuture<RequestVoteResponse> sendRequestVote(String peerId, RequestVoteRequest request)` | `public` | Fails fast if closed or unknown peer; serializes to `RequestVoteRpcRequest`, attaches `rpcTimeout` deadline, and bridges `StreamObserver` callbacks into a `CompletableFuture`. |
| `CompletableFuture<AppendEntriesResponse> sendAppendEntries(String peerId, AppendEntriesRequest request)` | `public` | Fails fast if closed or unknown peer; serializes header and `LogEntry` payloads via `ByteString.copyFrom`, attaches `rpcTimeout` deadline, and completes the returned `CompletableFuture` asynchronously. |
| `void close()` | `public` | Idempotently shuts down all peer `ManagedChannel`s gracefully with a 2 s timeout before `shutdownNow()`. |

---

## 5. Module: `broker` (`com.raftlog.broker`)

### `LogBroker`
**File:** `broker/src/main/java/com/raftlog/broker/LogBroker.java`
Client-facing facade over `RaftNode` enforcing committed-only read visibility (`highWatermark`) and leader write routing.

#### Functions
| Function | Visibility | Description |
| :--- | :--- | :--- |
| `LogBroker(RaftNode raftNode)` | `public` | Wraps a non-null `RaftNode`. |
| `CompletableFuture<Long> append(byte[] payload)` | `public` | Proposes `payload` through `raftNode.propose(payload)`, completing with its 1-based committed offset or failing with `NotLeaderException` (with leader hint) on followers. |
| `Optional<LogEntry> read(long offset)` | `public` | Returns the committed entry at `offset` via `raftNode.readCommitted(offset)`; never exposes uncommitted entries beyond `highWatermark()`. |
| `List<LogEntry> readRange(long fromOffset, long toOffsetInclusive)` | `public` | Returns committed entries in `[fromOffset, min(toOffsetInclusive, highWatermark())]`. |
| `long highWatermark()` | `public` | Returns `raftNode.commitIndex()` (`0` if empty). |
| `Optional<String> leaderId()` | `public` | Returns `raftNode.leaderId()`. |
| `void close()` | `public` | Marks the broker closed (`ensureOpen()` rejects subsequent operations). |
| `void ensureOpen()` | `private` | Throws `IllegalStateException` if `closed`. |

---

## 6. Phase 3 Additions Reference

### `storage` Compaction & Locking Additions
- **`SegmentedWal.LOCK_FILE_NAME` (`"LOCK"`):** Exclusive `FileLock` acquired in `open()` and released in `close()` / error paths.
- **`SegmentedWal.open(Path, long, boolean, long expectedFirstIndex)`:** Validates first discovered segment matches `expectedFirstIndex` (default `1L`).
- **`LogSegment.rollbackWrite(long targetSize, IOException primary)`:** Truncates partially written/unsynced bytes on `IOException` during `append()` or `appendBatch()`.
- **`WriteAheadLog.truncatePrefix(long upToIndexInclusive)`:** Deletes sealed prefix segments `<= upToIndexInclusive` (and creates a fresh empty active segment at `upToIndexInclusive + 1` when compacting through `lastIndex`).
- **`WriteAheadLog.resetToIndex(long nextBaseIndex)`:** Replaces all segments with a fresh empty segment at `nextBaseIndex` when a follower installs a snapshot ahead of its log.

### `raft` & `transport` Snapshot Additions
- **`Snapshot(long lastIncludedIndex, long lastIncludedTerm, byte[] data)`:** Immutable defensively copied snapshot record.
- **`SnapshotStore` / `FileSnapshotStore`:** Atomic CRC32-protected snapshot persistence (`magic 0x5246534E`, temp write + `fsync` + `ATOMIC_MOVE` + dir sync).
- **`SnapshotStateMachine extends StateMachine`:** Adds `byte[] takeSnapshot()` and `void restoreSnapshot(byte[] data)`.
- **`InstallSnapshotRequest` / `InstallSnapshotResponse`:** Domain records and corresponding `RaftService.InstallSnapshot` gRPC RPC in `raft.proto`, `GrpcRaftServer`, and `GrpcRaftTransport`.
- **`RaftNode` additions:** `takeSnapshot()`, `handleInstallSnapshot()`, automatic `InstallSnapshot` dispatch in `sendHeartbeats()`, `lastLogIndex()`, `lastLogTerm()`, `nextHeartbeatNanos` cadence tracking, `AppendEntries` contiguity validation, and `maxAppendEntriesCount`/`maxAppendEntriesBytes` batch capping in `RaftConfig`.

### `broker` Cluster Server (`RaftHttpServer`, `RaftNodeServerMain`)
- **`RaftHttpServer`:** JDK 21 virtual-thread `HttpServer` exposing `GET /health`, `GET /status`, `POST /append` (`503` + `X-Raft-Leader` hint on followers), and `GET /read/{offset}`.
- **`RaftNodeServerMain`:** Environment-driven cluster node launcher (`NODE_ID`, `RAFT_PORT`, `HTTP_PORT`, `DATA_DIR`, `PEERS`) packaged into `broker/target/raft-node-server.jar` for `Dockerfile` & `docker-compose.yml`.

### `chaos` Module (`com.raftlog.chaos`)
- **`ChaosConfig(int nodeCount, long seed, double dropRate, double duplicateOrReorderRate, int simulationSteps)`**
- **`ChaosReport(...)`:** Deterministic run metrics and violation counters (`electionSafetyViolations`, `logMatchingViolations`, `stateMachineSafetyViolations`).
- **`ChaosCluster`:** Seeded single-thread deterministic fault-injection cluster (`create`, `runFaultSimulation`, `healAllFaults`, `stabilizeAndVerifyConvergence`, `activeLeaderCount`, `committedCount`, `allNodesHaveIdenticalAppliedLogs`, `close`).

### `bench` Module (`com.raftlog.bench`)
- **`RecordCodecBenchmark`:** JMH throughput benchmark for `RecordCodec.encodeInto` and `RecordCodec.decode`.
- **`SegmentedWalBenchmark`:** JMH benchmark comparing single `fsync`, non-synced append, batched `appendBatch` (amortized `fsync`), and multi-segment random point reads.

---

## 7. Test Suite Index

| Module | Test Suites | Tests | Focus |
| :--- | :---: | :---: | :--- |
| `storage` | 6 (`LogEntryTest`, `LogSegmentTest`, `RecordCodecTest`, `SegmentedWalTest`, `SegmentedWalCrashRecoveryTest`, `SegmentedWalCompactionTest`) | 81 | Framing, CRC32, rollover, `LOCK`, write rollback, prefix validation, compaction, exhaustive crash recovery. |
| `raft` | 5 (`RaftStateStoreTest`, `RaftNodeElectionTest`, `RaftNodeReplicationTest`, `SnapshotStoreTest`, `RaftSnapshotTest`) | 23 | Hard-state, elections, heartbeat cadence, contiguity & batch capping, replication, §5.4.2 safety, snapshots & `InstallSnapshot`. |
| `transport` | 1 (`GrpcRaftTransportTest`) | 2 | Loopback gRPC `RequestVote` & `AppendEntries` round-trip and unreachable peer errors. |
| `broker` | 3 (`LogBrokerTest`, `ClusterEndToEndTest`, `RaftHttpServerTest`) | 6 | `LogBroker` high-watermark reads, live 3-node gRPC failover, and HTTP API endpoints. |
| `chaos` | 1 (`RaftChaosSimulatorTest`) | 2 | Seeded 5-node fault-injection safety & deterministic reproducibility. |
| `bench` | 1 (`BenchSmokeTest`) | 2 | JMH benchmark smoke verification. |
| **Total** | **17 test suites** | **116** | **All passing under `-Xlint:all -Werror`** |
