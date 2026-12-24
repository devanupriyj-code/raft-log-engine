package com.raftlog.raft;

/**
 * Receiver-side handler for incoming Raft consensus RPCs.
 */
public interface RaftRpcHandler {

    RequestVoteResponse handleRequestVote(RequestVoteRequest request);

    AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request);

    default InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest request) {
        return new InstallSnapshotResponse(request.term(), false);
    }
}
