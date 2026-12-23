package com.raftlog.raft;

import com.raftlog.storage.LogEntry;

import java.util.List;
import java.util.Objects;

/**
 * Raft {@code AppendEntries} RPC arguments for both heartbeats and log replication (Raft §5.3).
 */
public record AppendEntriesRequest(
        long term,
        String leaderId,
        long prevLogIndex,
        long prevLogTerm,
        List<LogEntry> entries,
        long leaderCommit) {

    public AppendEntriesRequest {
        if (term < 0) {
            throw new IllegalArgumentException("term must be >= 0, got: " + term);
        }
        Objects.requireNonNull(leaderId, "leaderId must not be null");
        if (leaderId.isBlank()) {
            throw new IllegalArgumentException("leaderId must not be blank");
        }
        if (prevLogIndex < 0) {
            throw new IllegalArgumentException("prevLogIndex must be >= 0, got: " + prevLogIndex);
        }
        if (prevLogTerm < 0) {
            throw new IllegalArgumentException("prevLogTerm must be >= 0, got: " + prevLogTerm);
        }
        Objects.requireNonNull(entries, "entries must not be null");
        entries = List.copyOf(entries);
        if (leaderCommit < 0) {
            throw new IllegalArgumentException("leaderCommit must be >= 0, got: " + leaderCommit);
        }
    }
}
