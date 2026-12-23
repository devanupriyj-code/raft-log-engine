package com.raftlog.raft;

/**
 * Raft {@code RequestVote} RPC response (Raft §5.2).
 */
public record RequestVoteResponse(long term, boolean voteGranted) {

    public RequestVoteResponse {
        if (term < 0) {
            throw new IllegalArgumentException("term must be >= 0, got: " + term);
        }
    }
}
