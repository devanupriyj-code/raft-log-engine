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
     * Reads the committed entry at {@code offset} from this node's local high watermark, or
     * {@link Optional#empty()} if not yet committed locally.
     *
     * <p>For linearizable reads that prevent partitioned stale leaders from serving stale data,
     * use {@link #readLinearizable(long)}.
     */
    public Optional<LogEntry> read(long offset) throws IOException {
        return readLocal(offset);
    }

    /**
     * Explicit alias for local high-watermark reads without a leader quorum round-trip.
     */
    public Optional<LogEntry> readLocal(long offset) throws IOException {
        ensureOpen();
        return raftNode.readCommitted(offset);
    }

    /**
     * Performs a linearizable read at {@code offset} via Raft §8 {@code ReadIndex}, confirming
     * active leadership with a quorum heartbeat round before reading.
     *
     * <p>Fails with {@link NotLeaderException} on followers or stepped-down leaders, and with
     * {@link IOException} if a partitioned leader cannot reach a quorum.
     */
    public CompletableFuture<Optional<LogEntry>> readLinearizable(long offset) {
        if (closed) {
            return CompletableFuture.failedFuture(new IllegalStateException("LogBroker is closed"));
        }
        return raftNode.readCommittedLinearizable(offset);
    }

    /**
     * Reads committed entries in {@code [fromOffset, min(toOffsetInclusive, highWatermark())] }
     * from this node's local high watermark.
     */
    public List<LogEntry> readRange(long fromOffset, long toOffsetInclusive) throws IOException {
        return readRangeLocal(fromOffset, toOffsetInclusive);
    }

    /**
     * Explicit alias for local high-watermark range reads without a leader quorum round-trip.
     */
    public List<LogEntry> readRangeLocal(long fromOffset, long toOffsetInclusive) throws IOException {
        ensureOpen();
        return raftNode.readCommittedRange(fromOffset, toOffsetInclusive);
    }

    /**
     * Performs a linearizable range read via Raft §8 {@code ReadIndex}, confirming active
     * leadership with a quorum heartbeat round before reading.
     */
    public CompletableFuture<List<LogEntry>> readRangeLinearizable(long fromOffset, long toOffsetInclusive) {
        if (closed) {
            return CompletableFuture.failedFuture(new IllegalStateException("LogBroker is closed"));
        }
        return raftNode.readCommittedRangeLinearizable(fromOffset, toOffsetInclusive);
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
