package com.raftlog.raft;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for durable Raft hard-state persistence ({@code currentTerm} and {@code votedFor}).
 */
class RaftStateStoreTest {

    @TempDir
    Path tempDir;

    @Test
    void returnsInitialStateWhenFileDoesNotExist() throws IOException {
        Path statePath = tempDir.resolve("node-1/raft-state.bin");

        try (RaftStateStore store = FileRaftStateStore.open(statePath)) {
            RaftState state = store.load();
            assertThat(state.currentTerm()).isZero();
            assertThat(state.votedFor()).isEmpty();
        }
    }

    @Test
    void persistsTermAndVoteAcrossReopenAndUpdatesAtomically() throws IOException {
        Path statePath = tempDir.resolve("node-1/raft-state.bin");

        try (RaftStateStore store = FileRaftStateStore.open(statePath)) {
            store.save(new RaftState(3L, Optional.of("node-2")));
            assertThat(store.load()).isEqualTo(new RaftState(3L, Optional.of("node-2")));

            // Advancing to a higher term clears votedFor
            store.save(new RaftState(4L, Optional.empty()));
            assertThat(store.load()).isEqualTo(new RaftState(4L, Optional.empty()));

            store.save(new RaftState(4L, Optional.of("node-1")));
        }

        // Reopen after simulated restart
        try (RaftStateStore reopened = FileRaftStateStore.open(statePath)) {
            assertThat(reopened.load()).isEqualTo(new RaftState(4L, Optional.of("node-1")));
        }

        // No leftover temporary files after atomic rename
        try (var files = Files.list(statePath.getParent())) {
            assertThat(files.map(p -> p.getFileName().toString()).toList())
                    .containsExactly("raft-state.bin");
        }
    }

    @Test
    void rejectsInvalidTermAndCorruptedStateFile() throws IOException {
        assertThatThrownBy(() -> new RaftState(-1L, Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RaftState(1L, Optional.of("")))
                .isInstanceOf(IllegalArgumentException.class);

        Path statePath = tempDir.resolve("corrupted.bin");
        Files.write(statePath, new byte[]{0x01, 0x02, 0x03});

        try (RaftStateStore store = FileRaftStateStore.open(statePath)) {
            assertThatThrownBy(store::load)
                    .isInstanceOf(IOException.class);
        }
    }

    @Test
    void deletesOrphanedTempFileWhenSaveFailsMidWrite() throws IOException {
        Path statePath = tempDir.resolve("node-fail/raft-state.bin");
        Path tmpPath = tempDir.resolve("node-fail/raft-state.bin.tmp");

        // Persist an initial valid state first
        try (RaftStateStore initial = FileRaftStateStore.open(statePath)) {
            initial.save(new RaftState(2L, Optional.of("node-1")));
        }

        // Simulate partial write + fsync IOException on the .tmp sibling
        try (RaftStateStore faulty = FileRaftStateStore.openForTest(statePath, (tmp, buf) -> {
            Files.write(tmp, new byte[]{0x52, 0x46});
            throw new IOException("Simulated fsync failure");
        })) {
            assertThatThrownBy(() -> faulty.save(new RaftState(5L, Optional.of("node-2"))))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Simulated fsync failure");
        }

        // Temp file must be cleaned up and prior committed state must remain intact
        assertThat(tmpPath).doesNotExist();
        try (RaftStateStore reopened = FileRaftStateStore.open(statePath)) {
            assertThat(reopened.load()).isEqualTo(new RaftState(2L, Optional.of("node-1")));
        }
    }
}
