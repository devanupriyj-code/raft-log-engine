package com.raftlog.raft;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable configuration for a {@link RaftNode}.
 */
public record RaftConfig(
        String nodeId,
        List<String> peerIds,
        Duration electionTimeoutMin,
        Duration electionTimeoutMax,
        Duration heartbeatInterval,
        int maxAppendEntriesCount,
        int maxAppendEntriesBytes) {

    /** Default maximum number of log entries sent in a single {@code AppendEntries} RPC. */
    public static final int DEFAULT_MAX_APPEND_ENTRIES_COUNT = 1_000;

    /** Default maximum payload bytes sent in a single {@code AppendEntries} RPC (4 MiB). */
    public static final int DEFAULT_MAX_APPEND_ENTRIES_BYTES = 4 * 1024 * 1024;

    public RaftConfig(
            String nodeId,
            List<String> peerIds,
            Duration electionTimeoutMin,
            Duration electionTimeoutMax,
            Duration heartbeatInterval) {
        this(
                nodeId,
                peerIds,
                electionTimeoutMin,
                electionTimeoutMax,
                heartbeatInterval,
                DEFAULT_MAX_APPEND_ENTRIES_COUNT,
                DEFAULT_MAX_APPEND_ENTRIES_BYTES);
    }

    public RaftConfig {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        if (nodeId.isBlank()) {
            throw new IllegalArgumentException("nodeId must not be blank");
        }
        Objects.requireNonNull(peerIds, "peerIds must not be null");
        peerIds = List.copyOf(peerIds);
        Set<String> seenPeers = new HashSet<>(peerIds.size());
        for (String peerId : peerIds) {
            if (peerId == null || peerId.isBlank()) {
                throw new IllegalArgumentException("peerIds must not contain null or blank entries");
            }
            if (peerId.equals(nodeId)) {
                throw new IllegalArgumentException("peerIds must not contain self nodeId: " + nodeId);
            }
            if (!seenPeers.add(peerId)) {
                throw new IllegalArgumentException("peerIds must not contain duplicate peerId: " + peerId);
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
        if (maxAppendEntriesCount < 1) {
            throw new IllegalArgumentException(
                    "maxAppendEntriesCount must be >= 1, got: " + maxAppendEntriesCount);
        }
        if (maxAppendEntriesBytes < 1) {
            throw new IllegalArgumentException(
                    "maxAppendEntriesBytes must be >= 1, got: " + maxAppendEntriesBytes);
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
