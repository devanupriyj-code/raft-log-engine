package com.raftlog.raft;

import java.util.Arrays;
import java.util.Objects;

/**
 * Immutable Raft state machine snapshot capturing all state up through
 * {@code (lastIncludedIndex, lastIncludedTerm)}.
 */
public record Snapshot(long lastIncludedIndex, long lastIncludedTerm, byte[] data) {

    public Snapshot {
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
        if (!(o instanceof Snapshot other)) {
            return false;
        }
        return lastIncludedIndex == other.lastIncludedIndex
                && lastIncludedTerm == other.lastIncludedTerm
                && Arrays.equals(data, other.data);
    }

    @Override
    public int hashCode() {
        int result = Long.hashCode(lastIncludedIndex);
        result = 31 * result + Long.hashCode(lastIncludedTerm);
        result = 31 * result + Arrays.hashCode(data);
        return result;
    }

    @Override
    public String toString() {
        return "Snapshot[lastIncludedIndex=" + lastIncludedIndex
                + ", lastIncludedTerm=" + lastIncludedTerm
                + ", dataBytes=" + data.length + "]";
    }
}
