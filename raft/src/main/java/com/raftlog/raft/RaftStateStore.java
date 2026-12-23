package com.raftlog.raft;

import java.io.IOException;

/**
 * Persistent storage for Raft hard-state ({@code currentTerm} and {@code votedFor}).
 */
public interface RaftStateStore extends AutoCloseable {

    /**
     * Loads the persisted Raft state, returning {@link RaftState#INITIAL} if none exists yet.
     */
    RaftState load() throws IOException;

    /**
     * Atomically and durably persists {@code state} to disk.
     */
    void save(RaftState state) throws IOException;

    @Override
    void close() throws IOException;
}
