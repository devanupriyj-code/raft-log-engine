# Phase 1 Design: Crash-Safe Segmented Write-Ahead Log (`storage`)

## 1. Objective & Invariants
The `storage` module provides durable, crash-safe, append-only persistence for Raft log entries using pure Java 21 NIO (`FileChannel`, `ByteBuffer`, `CRC32`, `fsync`).

**Core Invariants:**
1. **Durability:** Once `append()` (with sync enabled) returns to the caller, the entry survives OS/process crash (`kill -9`) and power loss via `FileChannel.force(true)`.
2. **Contiguous 1-Based Indexing:** Log indices are strictly sequential (`1, 2, 3, ...`; index `0` is the empty-log sentinel). Gaps are forbidden.
3. **Corruption Detection:** Every persisted record carries a CRC32 checksum. Silent bit flips or partial writes are detected on read/recovery.
4. **Raft Conflict Truncation:** The WAL supports truncating uncommitted suffix entries (`truncateSuffix(fromIndex)`) when a follower reconciles a diverging log with a new leader, and prefix compaction (`truncatePrefix(upToIndex)`) in Phase 3 for snapshots.

---

## 2. Binary Record Format (Big-Endian)

Every entry on disk is framed identically:

```text
Offset   0               4               8               16              24
        +---------------+---------------+---------------+---------------+-------------------+
        | length (4 B)  |  crc32 (4 B)  |   term (8 B)  |  index (8 B)  |  payload (N B)    |
        +---------------+---------------+---------------+---------------+-------------------+
        |<------- 8-byte prefix ------->|<----------------- length bytes ------------------>|
                                         |<------------- covered by CRC32 ----------------->|
```

| Field | Type | Size | Rules / Notes |
| :--- | :--- | :--- | :--- |
| `length` | `int32` | 4 B | Byte length of body: `16 + payload.length`. Must satisfy `16 <= length <= 16 + MAX_PAYLOAD_BYTES`. |
| `crc32` | `int32` | 4 B | Lower 32 bits of `java.util.zip.CRC32` computed over `[term][index][payload]`. |
| `term` | `int64` | 8 B | Raft election term (`>= 0`). |
| `index` | `int64` | 8 B | 1-based monotonically increasing Raft log index (`>= 1`). |
| `payload` | `byte[]` | `N` B | Opaque client command bytes (`0 <= N <= 16 MiB`). `0`-byte payloads are valid (used for Raft leader no-op entries). |

- **Total frame size:** `24 + payload.length` bytes.
- **Why CRC covers `[term][index][payload]`:** A single contiguous slice checksums all metadata and payload with zero extra copying. If `length` itself is corrupted, the read either hits premature EOF or frames the wrong slice, causing a CRC mismatch.

---

## 3. On-Disk Segment Layout & Rollover

A single unbounded file makes compaction and crash scans slow. The WAL splits the log into fixed-cap **segment files** inside a data directory:

```text
data/node-1/wal/
├── 00000000000000000001.wal   # Sealed segment: indices [1 .. 4200]
├── 00000000000000004201.wal   # Sealed segment: indices [4201 .. 8510]
└── 00000000000000008511.wal   # Active segment: appends go here
```

- **Naming:** `<20-digit zero-padded baseIndex>.wal` so lexicographical sort equals chronological index order.
- **Rollover:** When appending a frame would cause the active segment to exceed `maxSegmentSizeBytes` (default `64 MiB`, configurable down to small values in tests), the active segment is synced and sealed, and a new segment is created starting at `nextIndex`.
- **In-Memory Index:** Each open segment maintains an in-memory offset map (`index -> fileByteOffset`) rebuilt on startup scan, giving $O(1)$ random reads inside a segment and $O(\log S)$ segment lookup via binary search over `baseIndex`.
- **Directory Durability:** When creating a new segment file, the parent directory itself should be synced (where supported by the OS) so the directory entry survives crashes.

---

## 4. Crash Recovery Policy

On startup, the WAL scans segments in ascending `baseIndex` order:
1. Read records sequentially from offset `0`, validating frame length, CRC32 checksum, and contiguous `index` sequence.
2. **Torn Tail Write (Active/Last Segment Only):** If a crash occurred mid-write, the last record of the **final** segment may be truncated (EOF mid-frame) or fail CRC. Because that write never completed `fsync` and was never acknowledged, recovery safely **truncates the final segment back to the last valid record boundary** (`channel.truncate(lastValidOffset)` + `force(true)`).
3. **Mid-Log Corruption (Hard Failure):** If a CRC mismatch or structural corruption occurs in an **earlier (sealed)** segment—or before the tail of the final segment—recovery **fails fast** with `CorruptedRecordException` rather than silently discarding committed history.

---

## 5. Planned Public API (`com.raftlog.storage`)

```java
public interface WriteAheadLog extends AutoCloseable {
    long append(LogEntry entry);                   // Persists & fsyncs; returns entry index
    void appendBatch(List<LogEntry> entries);      // Amortizes fsync across a batch (Phase 3 ready)
    Optional<LogEntry> read(long index);           // O(log S) segment + O(1) offset lookup
    List<LogEntry> readRange(long fromIndex, long toIndexInclusive);
    void truncateSuffix(long fromIndex);           // Deletes entries >= fromIndex (Raft conflict resolution)
    long firstIndex();                             // 0 if empty
    long lastIndex();                              // 0 if empty
    long lastTerm();                               // 0 if empty
}
```

---

## 6. Phase 1 Milestones
- **Milestone 1.1 (Current):** Project scaffold, design doc, `LogEntry`, `RecordCodec`, `CorruptedRecordException`, and framing unit tests.
- **Milestone 1.2:** Single-file `LogSegment` (`FileChannel`, `force(true)`, in-memory offset index, torn-tail recovery).
- **Milestone 1.3:** Multi-segment `SegmentedWal` implementing `WriteAheadLog` (rollover, binary search lookup, `truncateSuffix`).
- **Milestone 1.4:** Crash-simulation test suite (partial headers, partial payloads, bit-flips, trailing garbage, restart loops) + Phase 1 review before starting Phase 2 (gRPC & Raft).
