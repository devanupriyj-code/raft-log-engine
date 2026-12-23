package com.raftlog.raft;

import java.util.Objects;

/**
 * Raft {@code RequestVote} RPC arguments (Raft §5.2).
 */
public record RequestVoteRequest(long term, String candidateId, long lastLogIndex, long lastLogTerm) {

    public RequestVoteRequest {
        if (term < 0) {
            throw new IllegalArgumentException("term must be >= 0, got: " + term);
        }
        Objects.requireNonNull(candidateId, "candidateId must not be null");
        if (candidateId.isBlank()) {
            throw new IllegalArgumentException("candidateId must not be blank");
        }
        if (lastLogIndex < 0) {
            throw new IllegalArgumentException("lastLogIndex must be >= 0, got: " + lastLogIndex);
        }
        if (lastLogTerm < 0) {
            throw new IllegalArgumentException("lastLogTerm must be >= 0, got: " + lastLogTerm);
        }
    }
}
