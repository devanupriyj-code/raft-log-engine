package com.raftlog.raft;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;

/**
 * Outbound peer-to-peer RPC transport abstraction for Raft nodes.
 */
public interface RaftTransport extends AutoCloseable {

    CompletableFuture<RequestVoteResponse> sendRequestVote(String peerId, RequestVoteRequest request);

    CompletableFuture<AppendEntriesResponse> sendAppendEntries(String peerId, AppendEntriesRequest request);

    default CompletableFuture<InstallSnapshotResponse> sendInstallSnapshot(
            String peerId, InstallSnapshotRequest request) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("InstallSnapshot not supported by this transport"));
    }

    @Override
    void close() throws IOException;
}
