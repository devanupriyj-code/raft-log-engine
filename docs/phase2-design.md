# Phase 2 Design: Multi-Node Raft Consensus, gRPC Transport & Client Broker (`raft`, `transport`, `broker`)

## 1. Overview & Layering

Phase 2 builds a fault-tolerant, multi-node Raft consensus layer, a non-blocking gRPC + Protobuf wire transport, and a client-facing log broker on top of the Phase 1 crash-safe WAL (`storage`).

```text
+-----------------------------------------------------------------------+
|  broker  : LogBroker / RaftHttpServer / RaftNodeServerMain            |
|            (High-watermark reads, leader hints, HTTP client API)      |
+-----------------------------------+-----------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------+
|  raft    : RaftNode / FileRaftStateStore / FileSnapshotStore          |
|            (Elections, replication, §5.3 fast rollback, §5.4 safety)  |
+------------------+--------------------------------+-------------------+
                   |                                |
                   v                                v
+----------------------------------+  +---------------------------------+
|  storage : WriteAheadLog         |  |  transport : GrpcRaftServer &   |
|            (SegmentedWal, CRC32) |  |              GrpcRaftTransport  |
+----------------------------------+  +---------------------------------+
```

**Design Separation:**
- `raft` has **zero** dependency on gRPC or Netty; it communicates purely through the `RaftTransport` and `RaftRpcHandler` interfaces. This allows deterministic single-threaded unit tests and the Phase 3 `chaos` simulator to swap in an in-memory fault-injecting network without mocking threads or sockets.

---

## 2. Raft Role & State Transitions (`RaftNode`)

```text
                    election timeout
             +----------------------------+
             |                            v
      +------+-----+              +-------+-----+   receives majority votes   +--------+
      |  FOLLOWER  |<-------------|  CANDIDATE  |---------------------------->| LEADER |
      +------------+              +-------------+                             +---+----+
             ^    discovers leader / higher term                                  |
             |                                                                    |
             +------------------------ discovers higher term ---------------------+
```

### Core Safety Invariants
1. **Election Safety (§5.2):** Each node persists `(currentTerm, votedFor)` durably via `FileRaftStateStore.save()` *before* granting any `RequestVote` response. At most one vote is granted per term, and restarts never forget a prior vote.
2. **Log Up-to-Date Restriction (§5.4.1):** A voter grants a vote only if the candidate's log is at least as up-to-date as its own:
   - `candidate.lastLogTerm > voter.lastLogTerm`, OR
   - `candidate.lastLogTerm == voter.lastLogTerm && candidate.lastLogIndex >= voter.lastLogIndex`.
3. **Log Matching & Fast Conflict Backtracking (§5.3):**
   - Followers validate `prevLogIndex` / `prevLogTerm` and strict index contiguity before mutating the WAL.
   - Conflicting uncommitted suffix entries are truncated via `wal.truncateSuffix()`, while entries at `index <= commitIndex` are strictly guarded against truncation.
   - On `prevLogTerm` mismatch, the follower computes `conflictTerm` and `conflictIndex` (the first index of `conflictTerm`, or `lastLogIndex + 1` if its log is too short). The leader jumps `nextIndex` directly past the conflicting term (or to its own last index of `conflictTerm` + 1), reconciling long diverged suffixes in **1 RPC per conflicting term** instead of $O(N)$ round-trips.
4. **Leader Commit Safety & No-Op Liveness (§5.4.2):** A leader only advances `commitIndex` to index $N$ when a majority of nodes have `matchIndex >= N` **and** `log[N].term == currentTerm`. Immediately upon winning an election, `becomeLeaderLocked()` appends a 0-byte no-op entry at `currentTerm` (`leaderNoOpIndex`) and triggers immediate replication so prior-term entries and post-restart history commit without waiting for a new client write.
5. **Bounded Replication & Pipelining Protection:**
   - Outbound `AppendEntries` batches are bounded by `maxEntriesPerAppend` and `maxBytesPerAppend` (`RaftConfig`) to prevent OOM or gRPC frame overflow when catching up lagging followers.
   - `inFlightReplicationPeers` ensures at most one replication RPC is in flight per peer at any instant, preventing heartbeat pile-ups against slow peers.
   - When `start()` is active, `propose()` immediately schedules `sendHeartbeats()` on the background executor rather than waiting for the next periodic heartbeat tick.
6. **Linearizable Reads (§8 `ReadIndex`):**
   - `RaftNode.readIndex()` verifies leadership via a quorum heartbeat round after the leader's no-op entry has committed, records the leader's `commitIndex` as `readIndex`, and completes only once `lastApplied >= readIndex` (or fails immediately if the leader steps down, loses quorum, or closes).
   - `readCommittedLinearizable(index)` and `readCommittedRangeLinearizable(from, to)` compose `readIndex()` with bounded WAL reads so partitioned stale leaders can never serve stale data.

---

## 3. Crash-Safe Hard-State & Snapshot Persistence

### `FileRaftStateStore` Binary Format (Big-Endian)

```text
Offset   0               4               8               16                  20
        +---------------+---------------+---------------+-------------------+----------------------+
        |  magic (4 B)  |  crc32 (4 B)  |   term (8 B)  | votedForLen (4 B) | votedFor UTF-8 (N B) |
        +---------------+---------------+---------------+-------------------+----------------------+
        |    "RFST"     |               |<------------------ covered by CRC32 -------------------->|
```

### `FileSnapshotStore` Binary Format (Big-Endian)

```text
Offset   0               4               8                       16                      24             28
        +---------------+---------------+-----------------------+-----------------------+--------------+------------+
        |  magic (4 B)  |  crc32 (4 B)  | lastIncludedIdx (8 B) | lastIncludedTerm(8 B) | dataLen (4B) | data (N B) |
        +---------------+---------------+-----------------------+-----------------------+--------------+------------+
        |    "RFSN"     |               |<--------------------------- covered by CRC32 ----------------------------->|
```

**Atomic Write Protocol (Both Stores):**
1. Write full frame into sibling `<filename>.tmp`.
2. Call `FileChannel.force(true)` on the temp file.
3. Atomically replace the target file via `Files.move(tmp, target, ATOMIC_MOVE, REPLACE_EXISTING)`.
4. Sync the parent directory via `FileChannel.force(true)` (where supported by the OS).
5. On any `IOException` or runtime failure during steps 1–3, delete `<filename>.tmp` (`Files.deleteIfExists`), attaching any cleanup error as suppressed so orphaned `.tmp` files never accumulate.

---

## 4. Concurrency & Locking Model (`RaftNode`)

- All mutable consensus state (`currentTerm`, `votedFor`, `role`, `commitIndex`, `lastApplied`, `leaderNoOpIndex`, `nextIndex`, `matchIndex`, `pendingProposals`, `pendingReadIndexes`, `latestSnapshot`) is guarded by a single `ReentrantLock` (`RaftNode.lock`).
- **Non-Blocking State Machine Applier:** Committed entries are applied on a dedicated single-threaded `raft-applier` worker outside `RaftNode.lock`, preserving strict `stateMachineLock` → `lock` ordering so slow `StateMachine.apply()` calls never stall heartbeats or elections.
- **No Network I/O Under Lock:** `startElection()`, `sendHeartbeats()`, and `readIndex()` snapshot outbound RPC descriptors under `lock`, release `lock`, and only then dispatch asynchronous `RaftTransport` calls.
- **No Disk Snapshot Load Under Lock:** `RaftNode` caches the latest immutable `Snapshot` reference in memory; `InstallSnapshotRequest` construction (and any fallback disk read) occurs outside `RaftNode.lock`.
- **Dual Execution Modes:**
  - *Deterministic mode* (before `start()`): No background threads run; tests step elections and replication explicitly via `startElection()` and `sendHeartbeats()`.
  - *Live cluster mode* (after `start()`): A single daemon `ScheduledExecutorService` drives election timeouts, periodic heartbeats, and immediate post-`propose()` replication.

---

## 5. gRPC + Protobuf Wire Protocol (`transport`)

Defined in [`transport/src/main/proto/raft.proto`](../transport/src/main/proto/raft.proto):

| RPC | Request Fields | Response Fields | Notes |
| :--- | :--- | :--- | :--- |
| `RequestVote` | `term`, `candidate_id`, `last_log_index`, `last_log_term` | `term`, `vote_granted` | Unary non-blocking stub with per-RPC deadline |
| `AppendEntries` | `term`, `leader_id`, `prev_log_index`, `prev_log_term`, `repeated LogEntryProto entries`, `leader_commit` | `term`, `success`, `match_index`, `conflict_term`, `conflict_index` | Supports empty heartbeats and Raft §5.3 fast rollback |
| `InstallSnapshot` | `term`, `leader_id`, `last_included_index`, `last_included_term`, `bytes data` | `term`, `accepted` | Ships compacted state to lagging followers |

- Both `GrpcRaftServer` and `GrpcRaftTransport` enforce a `32 MiB` max inbound message size.
- Every outbound RPC sets `.withDeadlineAfter(rpcTimeoutMillis, TimeUnit.MILLISECONDS)`, failing with `DEADLINE_EXCEEDED` against slow or hung peers.

---

## 6. Client Broker & HTTP API Guarantees (`broker`)

- **`LogBroker`:**
  - **Write Durability:** `append(byte[] payload)` delegates to `RaftNode.propose(payload)` and completes with the 1-based committed log offset only after a majority quorum persists the entry to their WALs.
  - **Leader Routing:** Calling `append()` on a follower fails with `NotLeaderException` carrying `Optional<String> leaderHint()`.
  - **Linearizable & High-Watermark Reads:** `readLinearizable(offset)` and `readRangeLinearizable(from, to)` execute Raft §8 `ReadIndex` quorum confirmation before reading so partitioned leaders cannot serve stale data. `read(offset)` / `readLocal(offset)` and `readRange(...)` / `readRangeLocal(...)` perform local committed reads clamped strictly to `commitIndex` (`highWatermark()`), ensuring uncommitted local entries are never exposed.
  - **Lifecycle Guards:** Rejects `null` payloads with `NullPointerException` and fails/throws `IllegalStateException` on all operations after `close()`.
- **`RaftHttpServer` & `RaftNodeServerMain`:**
  - Exposes `POST /append`, `GET /read/{offset}` (supporting optional `?consistency=linearizable`), `GET /health`, and `GET /status`.
  - Enforces a bounded payload read limit (default `16 MiB`), returning `413 Payload Too Large` without buffering unbounded request bodies.
  - Wraps every handler in a structured error barrier (`400`, `413`, `503` with `X-Raft-Leader` for `NOT_LEADER` or `QUORUM_UNAVAILABLE`, `504` on linearizable read timeout, `500`) that always closes `HttpExchange`.
  - `RaftNodeServerMain.startNode()` loads `FileSnapshotStore` before opening `SegmentedWal` (via `openWithSnapshotIndex`) and rolls back all initialized resources in reverse order if startup fails partway.
