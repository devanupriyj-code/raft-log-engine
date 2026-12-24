package com.raftlog.raft;

import java.io.IOException;
import java.util.Optional;

/**
 * Durable storage for the latest Raft {@link Snapshot}.
 */
public interface SnapshotStore extends AutoCloseable {

    /**
     * Loads the latest persisted snapshot, or {@link Optional#empty()} if none exists.
     */
    Optional<Snapshot> load() throws IOException;

    /**
     * Atomically and durably persists {@code snapshot}, replacing any older snapshot.
     */
    void save(Snapshot snapshot) throws IOException;

    @Override
    void close() throws IOException;
}
