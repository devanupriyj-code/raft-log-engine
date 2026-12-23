package com.raftlog.raft;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Immutable configuration for a {@link RaftNode}.
 */
public record RaftConfig(
        String nodeId,
        List<String> peerIds,
        Duration electionTimeoutMin,
        Duration electionTimeoutMax,
        Duration heartbeatInterval) {

    public RaftConfig {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        if (nodeId.isBlank()) {
            throw new IllegalArgumentException("nodeId must not be blank");
        }
        Objects.requireNonNull(peerIds, "peerIds must not be null");
        peerIds = List.copyOf(peerIds);
        for (String peerId : peerIds) {
            if (peerId == null || peerId.isBlank()) {
                throw new IllegalArgumentException("peerIds must not contain null or blank entries");
            }
            if (peerId.equals(nodeId)) {
                throw new IllegalArgumentException("peerIds must not contain self nodeId: " + nodeId);
            }
        }
        Objects.requireNonNull(electionTimeoutMin, "electionTimeoutMin must not be null");
        Objects.requireNonNull(electionTimeoutMax, "electionTimeoutMax must not be null");
        Objects.requireNonNull(heartbeatInterval, "heartbeatInterval must not be null");
        if (electionTimeoutMin.isZero() || electionTimeoutMin.isNegative()) {
            throw new IllegalArgumentException("electionTimeoutMin must be > 0");
        }
        if (electionTimeoutMax.compareTo(electionTimeoutMin) < 0) {
            throw new IllegalArgumentException("electionTimeoutMax must be >= electionTimeoutMin");
        }
        if (heartbeatInterval.isZero() || heartbeatInterval.isNegative()) {
            throw new IllegalArgumentException("heartbeatInterval must be > 0");
        }
    }

    /** Total number of nodes in the cluster (self + peers). */
    public int clusterSize() {
        return 1 + peerIds.size();
    }

    /** Strict majority quorum size required for elections and commits. */
    public int quorumSize() {
        return (clusterSize() / 2) + 1;
    }
}
