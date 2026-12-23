package com.raftlog.raft;

/**
 * Receiver-side handler for incoming Raft consensus RPCs.
 */
public interface RaftRpcHandler {

    RequestVoteResponse handleRequestVote(RequestVoteRequest request);

    AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request);
}
