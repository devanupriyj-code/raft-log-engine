package com.raftlog.broker;

import com.raftlog.raft.NotLeaderException;
import com.raftlog.raft.RaftNode;
import com.raftlog.storage.LogEntry;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Client-facing append-only log broker built on top of a {@link RaftNode}.
 *
 * <p>Guarantees that clients only observe committed records up to {@link #highWatermark()},
 * and fails writes on non-leader nodes with {@link NotLeaderException} carrying a leader hint.
 */
public final class LogBroker implements AutoCloseable {

    private final RaftNode raftNode;
    private volatile boolean closed;

    public LogBroker(RaftNode raftNode) {
        this.raftNode = Objects.requireNonNull(raftNode, "raftNode must not be null");
    }

    /**
     * Proposes a payload to the Raft cluster and completes with its 1-based committed offset
     * once replicated to a majority quorum.
     *
     * <p>Fails exceptionally with {@link NotLeaderException} if this broker's node is not the leader.
     */
    public CompletableFuture<Long> append(byte[] payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        if (closed) {
            return CompletableFuture.failedFuture(new IllegalStateException("LogBroker is closed"));
        }
        return raftNode.propose(payload);
    }

    /**
     * Reads the committed entry at {@code offset}, or {@link Optional#empty()} if not yet committed.
     */
    public Optional<LogEntry> read(long offset) throws IOException {
        ensureOpen();
        return raftNode.readCommitted(offset);
    }

    /**
     * Reads committed entries in {@code [fromOffset, min(toOffsetInclusive, highWatermark())] }.
     */
    public List<LogEntry> readRange(long fromOffset, long toOffsetInclusive) throws IOException {
        ensureOpen();
        return raftNode.readCommittedRange(fromOffset, toOffsetInclusive);
    }

    /**
     * Returns the highest committed log offset visible to readers ({@code 0} if none committed yet).
     */
    public long highWatermark() {
        ensureOpen();
        return raftNode.commitIndex();
    }

    /**
     * Returns the current known Raft leader ID, if any.
     */
    public Optional<String> leaderId() {
        ensureOpen();
        return raftNode.leaderId();
    }

    @Override
    public void close() {
        closed = true;
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("LogBroker is closed");
        }
    }
}
