package com.raftlog.storage;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * Durable, crash-safe, append-only Write-Ahead Log for Raft log entries.
 *
 * <p>Log indices are strictly contiguous and 1-based; {@code 0} is the empty-log sentinel.
 */
public interface WriteAheadLog extends AutoCloseable {

    /**
     * Persists a single log entry and returns its 1-based log index.
     *
     * @param entry entry whose index must equal {@code lastIndex() + 1} (or {@code 1} if empty)
     * @return the persisted entry's log index
     * @throws IOException if writing or syncing to disk fails
     */
    long append(LogEntry entry) throws IOException;

    /**
     * Atomically validates and persists a contiguous batch of log entries.
     *
     * @param entries contiguous entries starting at the next expected log index
     * @throws IOException if writing or syncing to disk fails
     */
    void appendBatch(List<LogEntry> entries) throws IOException;

    /**
     * Reads the entry at {@code index}, verifying its CRC32 checksum.
     *
     * @param index 1-based log index
     * @return the entry, or {@link Optional#empty()} if not present in the log
     * @throws IOException if reading from disk fails
     */
    Optional<LogEntry> read(long index) throws IOException;

    /**
     * Reads all entries within {@code [fromIndex, toIndexInclusive]} present in the log.
     *
     * @param fromIndex        1-based start index (inclusive)
     * @param toIndexInclusive 1-based end index (inclusive)
     * @return ordered list of matching entries (empty if no entries fall in the range)
     * @throws IOException if reading from disk fails
     */
    List<LogEntry> readRange(long fromIndex, long toIndexInclusive) throws IOException;

    /**
     * Durably deletes all entries with index {@code >= fromIndex}.
     * Used during Raft conflict resolution when a follower reconciles a diverging log.
     *
     * @param fromIndex 1-based index from which to truncate (inclusive)
     * @throws IOException if truncating or deleting segment files fails
     */
    void truncateSuffix(long fromIndex) throws IOException;

    /**
     * Returns the first available log index, or {@code 0} if the log is empty.
     */
    long firstIndex();

    /**
     * Returns the last persisted log index, or {@code 0} if the log is empty.
     */
    long lastIndex();

    /**
     * Returns the Raft term of the last persisted entry, or {@code 0} if the log is empty.
     */
    long lastTerm();

    @Override
    void close() throws IOException;
}
