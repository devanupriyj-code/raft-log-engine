package com.raftlog.raft;

import java.util.Objects;
import java.util.Optional;

/**
 * Durable Raft hard-state that must be synced to stable storage before responding to RPCs.
 *
 * @param currentTerm latest term the server has seen (monotonically non-decreasing, {@code >= 0})
 * @param votedFor    candidate ID that received this node's vote in {@code currentTerm}, if any
 */
public record RaftState(long currentTerm, Optional<String> votedFor) {

    public static final RaftState INITIAL = new RaftState(0L, Optional.empty());

    public RaftState {
        if (currentTerm < 0) {
            throw new IllegalArgumentException("currentTerm must be >= 0, got: " + currentTerm);
        }
        Objects.requireNonNull(votedFor, "votedFor must not be null");
        if (votedFor.isPresent() && votedFor.get().isBlank()) {
            throw new IllegalArgumentException("votedFor must not be blank when present");
        }
    }
}
