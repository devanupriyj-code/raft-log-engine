package com.raftlog.raft;

/**
 * Raft {@code AppendEntries} RPC response (Raft §5.3).
 *
 * @param term       responder's current term, for leader to update itself
 * @param success    {@code true} if follower contained entry matching {@code prevLogIndex}/{@code prevLogTerm}
 * @param matchIndex highest log index known to match on the responder (or conflict hint on failure)
 */
public record AppendEntriesResponse(long term, boolean success, long matchIndex) {

    public AppendEntriesResponse {
        if (term < 0) {
            throw new IllegalArgumentException("term must be >= 0, got: " + term);
        }
        if (matchIndex < 0) {
            throw new IllegalArgumentException("matchIndex must be >= 0, got: " + matchIndex);
        }
    }
}
