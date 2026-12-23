package com.raftlog.raft;

/**
 * Current consensus role of a {@link RaftNode}.
 */
public enum RaftRole {
    FOLLOWER,
    CANDIDATE,
    LEADER
}
