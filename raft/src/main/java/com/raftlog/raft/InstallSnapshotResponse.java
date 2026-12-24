package com.raftlog.raft;

/**
 * Raft {@code InstallSnapshot} RPC response (Raft §7).
 */
public record InstallSnapshotResponse(long term, boolean accepted) {

    public InstallSnapshotResponse {
        if (term < 0) {
            throw new IllegalArgumentException("term must be >= 0, got: " + term);
        }
    }
}
