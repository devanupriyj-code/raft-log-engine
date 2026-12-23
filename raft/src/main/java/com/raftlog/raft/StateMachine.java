package com.raftlog.raft;

import com.raftlog.storage.LogEntry;

/**
 * Deterministic replicated state machine callback invoked in strict log-index order
 * once entries are committed by a Raft quorum.
 */
@FunctionalInterface
public interface StateMachine {

    void apply(LogEntry entry);
}
