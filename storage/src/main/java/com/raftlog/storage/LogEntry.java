package com.raftlog.storage;

import java.util.Arrays;
import java.util.Objects;

/**
 * An immutable Raft Write-Ahead Log entry.
 *
 * <p>Because Java arrays are mutable and default {@code record} equality compares arrays by
 * reference, this record defensively copies {@code payload} on construction and read, and
 * overrides {@link #equals(Object)}, {@link #hashCode()}, and {@link #toString()} for
 * value-based semantics.
 *
 * @param term    Raft election term ({@code >= 0})
 * @param index   1-based monotonically increasing Raft log index ({@code >= 1})
 * @param payload opaque command bytes (may be empty, e.g., for Raft leader no-op entries)
 */
public record LogEntry(long term, long index, byte[] payload) {

    public LogEntry {
        if (term < 0) {
            throw new IllegalArgumentException("term must be >= 0, got: " + term);
        }
        if (index < 1) {
            throw new IllegalArgumentException("index must be >= 1, got: " + index);
        }
        Objects.requireNonNull(payload, "payload must not be null");
        payload = payload.clone();
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }

    /**
     * Returns the payload length without triggering a defensive copy.
     */
    public int payloadLength() {
        return payload.length;
    }

    /**
     * Package-private direct access for internal serialization without redundant array copies.
     * Callers must never mutate the returned array.
     */
    byte[] payloadUnsafe() {
        return payload;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof LogEntry other)) {
            return false;
        }
        return term == other.term
                && index == other.index
                && Arrays.equals(payload, other.payload);
    }

    @Override
    public int hashCode() {
        int result = Long.hashCode(term);
        result = 31 * result + Long.hashCode(index);
        result = 31 * result + Arrays.hashCode(payload);
        return result;
    }

    @Override
    public String toString() {
        return "LogEntry[term=" + term + ", index=" + index + ", payloadBytes=" + payload.length + "]";
    }
}
