package com.raftlog.storage;

import java.util.Objects;

/**
 * Thrown when a persisted WAL record cannot be decoded due to truncation, invalid framing,
 * or a CRC32 checksum mismatch.
 */
public final class CorruptedRecordException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public enum Reason {
        /** Fewer than 8 bytes remained when reading the frame prefix. */
        TRUNCATED_HEADER,
        /** The declared body length was below the minimum metadata size or above the max limit. */
        INVALID_LENGTH,
        /** Fewer bytes remained than declared by the frame length prefix. */
        TRUNCATED_BODY,
        /** Computed CRC32 over [term][index][payload] did not match the stored checksum. */
        CRC_MISMATCH,
        /** Decoded term or index violated Raft log invariants (term < 0 or index < 1). */
        INVALID_METADATA
    }

    private final Reason reason;

    public CorruptedRecordException(Reason reason, String message) {
        super(message);
        this.reason = Objects.requireNonNull(reason, "reason must not be null");
    }

    public Reason reason() {
        return reason;
    }
}
