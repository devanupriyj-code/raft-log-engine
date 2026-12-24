package com.raftlog.raft;

import java.util.Arrays;
import java.util.Objects;

/**
 * Raft {@code InstallSnapshot} RPC request (Raft §7).
 */
public record InstallSnapshotRequest(
        long term,
        String leaderId,
        long lastIncludedIndex,
        long lastIncludedTerm,
        byte[] data) {

    public InstallSnapshotRequest {
        if (term < 0) {
            throw new IllegalArgumentException("term must be >= 0, got: " + term);
        }
        Objects.requireNonNull(leaderId, "leaderId must not be null");
        if (leaderId.isBlank()) {
            throw new IllegalArgumentException("leaderId must not be blank");
        }
        if (lastIncludedIndex < 1) {
            throw new IllegalArgumentException(
                    "lastIncludedIndex must be >= 1, got: " + lastIncludedIndex);
        }
        if (lastIncludedTerm < 0) {
            throw new IllegalArgumentException(
                    "lastIncludedTerm must be >= 0, got: " + lastIncludedTerm);
        }
        Objects.requireNonNull(data, "data must not be null");
        data = data.clone();
    }

    @Override
    public byte[] data() {
        return data.clone();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof InstallSnapshotRequest other)) {
            return false;
        }
        return term == other.term
                && lastIncludedIndex == other.lastIncludedIndex
                && lastIncludedTerm == other.lastIncludedTerm
                && leaderId.equals(other.leaderId)
                && Arrays.equals(data, other.data);
    }

    @Override
    public int hashCode() {
        int result = Long.hashCode(term);
        result = 31 * result + leaderId.hashCode();
        result = 31 * result + Long.hashCode(lastIncludedIndex);
        result = 31 * result + Long.hashCode(lastIncludedTerm);
        result = 31 * result + Arrays.hashCode(data);
        return result;
    }

    @Override
    public String toString() {
        return "InstallSnapshotRequest[term=" + term
                + ", leaderId=" + leaderId
                + ", lastIncludedIndex=" + lastIncludedIndex
                + ", lastIncludedTerm=" + lastIncludedTerm
                + ", dataBytes=" + data.length + "]";
    }
}
