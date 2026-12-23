package com.raftlog.raft;

import java.util.Objects;
import java.util.Optional;

/**
 * Thrown when a client attempts to append or propose a command on a node that is not currently
 * the Raft leader.
 */
public final class NotLeaderException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final String leaderHint;

    public NotLeaderException(Optional<String> leaderHint) {
        super(buildMessage(Objects.requireNonNull(leaderHint, "leaderHint must not be null")));
        this.leaderHint = leaderHint.orElse(null);
    }

    /**
     * Returns the ID of the last known Raft leader, if known.
     */
    public Optional<String> leaderHint() {
        return Optional.ofNullable(leaderHint);
    }

    private static String buildMessage(Optional<String> hint) {
        return hint.map(id -> "Node is not the Raft leader; current leader hint: " + id)
                .orElse("Node is not the Raft leader; leader unknown");
    }
}
