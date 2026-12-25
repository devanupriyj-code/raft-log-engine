package com.raftlog.raft;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Phase 3 TDD tests for durable Raft {@link Snapshot} persistence ({@link SnapshotStore}).
 */
class SnapshotStoreTest {

    @TempDir
    Path tempDir;

    @Test
    void returnsEmptyWhenNoSnapshotExistsYet() throws IOException {
        Path snapshotPath = tempDir.resolve("node-1/snapshot.bin");

        try (SnapshotStore store = FileSnapshotStore.open(snapshotPath)) {
            assertThat(store.load()).isEmpty();
        }
    }

    @Test
    void persistsAndAtomicallyReplacesSnapshotAcrossReopen() throws IOException {
        Path snapshotPath = tempDir.resolve("node-1/snapshot.bin");
        Snapshot first = new Snapshot(10L, 2L, "state-v1".getBytes(StandardCharsets.UTF_8));
        Snapshot newer = new Snapshot(25L, 4L, "state-v2-larger-payload".getBytes(StandardCharsets.UTF_8));

        try (SnapshotStore store = FileSnapshotStore.open(snapshotPath)) {
            store.save(first);
            assertThat(store.load()).contains(first);

            store.save(newer);
            assertThat(store.load()).contains(newer);
        }

        // Reopen and verify durability + zero leftover .tmp files
        try (SnapshotStore reopened = FileSnapshotStore.open(snapshotPath)) {
            assertThat(reopened.load()).contains(newer);
        }

        try (var files = Files.list(snapshotPath.getParent())) {
            assertThat(files.map(p -> p.getFileName().toString()).toList())
                    .containsExactly("snapshot.bin");
        }
    }

    @Test
    void defensivelyCopiesSnapshotDataAndRejectsInvalidOrCorruptedSnapshots() throws IOException {
        byte[] raw = new byte[]{1, 2, 3, 4};
        Snapshot snap = new Snapshot(5L, 1L, raw);
        raw[0] = 99;
        assertThat(snap.data()).containsExactly(1, 2, 3, 4);

        assertThatThrownBy(() -> new Snapshot(0L, 1L, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Snapshot(1L, -1L, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Snapshot(1L, 1L, null))
                .isInstanceOf(NullPointerException.class);

        // Corrupt the persisted snapshot file and verify load() fails fast
        Path snapshotPath = tempDir.resolve("corrupted-snapshot.bin");
        try (SnapshotStore store = FileSnapshotStore.open(snapshotPath)) {
            store.save(snap);
        }
        byte[] onDisk = Files.readAllBytes(snapshotPath);
        onDisk[onDisk.length - 1] ^= 0x01;
        Files.write(snapshotPath, onDisk);

        try (SnapshotStore reopened = FileSnapshotStore.open(snapshotPath)) {
            assertThatThrownBy(reopened::load).isInstanceOf(IOException.class);
        }
    }

    @Test
    void deletesOrphanedTempFileWhenSaveFailsMidWrite() throws IOException {
        Path snapshotPath = tempDir.resolve("node-fail/snapshot.bin");
        Path tmpPath = tempDir.resolve("node-fail/snapshot.bin.tmp");
        Snapshot initialSnap = new Snapshot(10L, 2L, "committed-v1".getBytes(StandardCharsets.UTF_8));

        try (SnapshotStore initial = FileSnapshotStore.open(snapshotPath)) {
            initial.save(initialSnap);
        }

        try (SnapshotStore faulty = FileSnapshotStore.openForTest(snapshotPath, (tmp, buf) -> {
            Files.write(tmp, new byte[]{0x52, 0x46, 0x53});
            throw new IOException("Simulated disk full");
        })) {
            Snapshot next = new Snapshot(20L, 3L, "aborted-v2".getBytes(StandardCharsets.UTF_8));
            assertThatThrownBy(() -> faulty.save(next))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Simulated disk full");
        }

        assertThat(tmpPath).doesNotExist();
        try (SnapshotStore reopened = FileSnapshotStore.open(snapshotPath)) {
            assertThat(reopened.load()).contains(initialSnap);
        }
    }
}
