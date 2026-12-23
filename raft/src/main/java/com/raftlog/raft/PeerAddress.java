package com.raftlog.raft;

import java.util.Objects;

/**
 * Network endpoint address of a Raft cluster peer.
 */
public record PeerAddress(String nodeId, String host, int port) {

    public PeerAddress {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        Objects.requireNonNull(host, "host must not be null");
        if (nodeId.isBlank()) {
            throw new IllegalArgumentException("nodeId must not be blank");
        }
        if (host.isBlank()) {
            throw new IllegalArgumentException("host must not be blank");
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("port must be in [1, 65535], got: " + port);
        }
    }
}
