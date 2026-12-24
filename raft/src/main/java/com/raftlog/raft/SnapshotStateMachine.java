package com.raftlog.raft;

/**
 * Extension of {@link StateMachine} that supports point-in-time serialization and restoration
 * for Raft log compaction and {@code InstallSnapshot} catch-up (Raft §7).
 */
public interface SnapshotStateMachine extends StateMachine {

    /**
     * Serializes the current state machine state into an opaque byte array.
     */
    byte[] takeSnapshot();

    /**
     * Replaces the current state machine state from a previously serialized snapshot.
     */
    void restoreSnapshot(byte[] data);
}
