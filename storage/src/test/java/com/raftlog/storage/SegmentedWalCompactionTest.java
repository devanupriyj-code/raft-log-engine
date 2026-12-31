package com.raftlog.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Phase 3 TDD tests for WAL prefix compaction ({@link WriteAheadLog#truncatePrefix(long)}).
 */
class SegmentedWalCompactionTest {

    @TempDir
    Path tempDir;

    @Test
    void truncatePrefixDeletesFullyCompactedSealedSegmentsAndPersistsAcrossReopen() throws IOException {
        Path walDir = tempDir.resolve("wal-compact");
        // 40B per entry, 100B cap => segments: [1,2], [3,4], [5,6], [7,8]
        long maxSegmentBytes = 100L;
        List<LogEntry> entries = new ArrayList<>();
        for (int i = 1; i <= 8; i++) {
            entries.add(entry(i <= 4 ? 1L : 2L, i, String.format("entry---%08d", i)));
        }

        long expectedFirstAfterCompact;
        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            wal.appendBatch(entries);
            assertThat(wal.segmentCount()).isEqualTo(4);

            // Compact everything up to index 4: segments [1,2] and [3,4] are fully <= 4 and deleted
            wal.truncatePrefix(4L);

            assertThat(wal.segmentCount()).isEqualTo(2);
            assertThat(wal.firstIndex()).isEqualTo(5L);
            assertThat(wal.lastIndex()).isEqualTo(8L);
            assertThat(wal.lastTerm()).isEqualTo(2L);
            assertThat(wal.read(1L)).isEmpty();
            assertThat(wal.read(4L)).isEmpty();
            assertThat(wal.readRange(1L, 8L)).containsExactlyElementsOf(entries.subList(4, 8));
            assertThat(listWalFiles(walDir)).containsExactly(
                    "00000000000000000005.wal",
                    "00000000000000000007.wal"
            );
            expectedFirstAfterCompact = wal.firstIndex();
        }

        // Reopen with expectedFirstIndex = 5 (from persisted snapshot metadata)
        try (SegmentedWal reopened = SegmentedWal.open(walDir, maxSegmentBytes, true, expectedFirstAfterCompact)) {
            assertThat(reopened.firstIndex()).isEqualTo(5L);
            assertThat(reopened.lastIndex()).isEqualTo(8L);
            assertThat(reopened.readRange(5L, 8L)).containsExactlyElementsOf(entries.subList(4, 8));

            LogEntry e9 = entry(2L, 9L, "entry---00000009");
            assertThat(reopened.append(e9)).isEqualTo(9L);
            assertThat(reopened.read(9L)).contains(e9);
        }
    }

    @Test
    void truncatePrefixMidSegmentKeepsPartiallyCoveredSegmentIntact() throws IOException {
        Path walDir = tempDir.resolve("wal-mid-compact");
        // Segments: [1,2], [3,4], [5,6]
        long maxSegmentBytes = 100L;
        List<LogEntry> entries = new ArrayList<>();
        for (int i = 1; i <= 6; i++) {
            entries.add(entry(1L, i, String.format("entry---%08d", i)));
        }

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            wal.appendBatch(entries);

            // Compact up to index 3: segment [1,2] is deleted, segment [3,4] still holds entry 4 so it is retained
            wal.truncatePrefix(3L);

            assertThat(wal.segmentCount()).isEqualTo(2);
            assertThat(wal.firstIndex()).isEqualTo(3L);
            assertThat(wal.lastIndex()).isEqualTo(6L);
            assertThat(wal.read(2L)).isEmpty();
            assertThat(wal.read(4L)).contains(entries.get(3));
            assertThat(wal.readRange(4L, 6L)).containsExactlyElementsOf(entries.subList(3, 6));
        }

        // Reopen using only the persisted snapshot boundary (lastIncludedIndex = 3) must succeed
        try (SegmentedWal reopened = SegmentedWal.openWithSnapshotIndex(walDir, maxSegmentBytes, true, 3L)) {
            assertThat(reopened.firstIndex()).isEqualTo(3L);
            assertThat(reopened.lastIndex()).isEqualTo(6L);
            assertThat(reopened.readRange(4L, 6L)).containsExactlyElementsOf(entries.subList(3, 6));
        }

        // Deleting [3,4] leaves baseIndex=5 > snapshotIndex+1 (4) and must fail fast
        Files.delete(walDir.resolve(LogSegment.fileName(3L)));
        assertThatThrownBy(() -> SegmentedWal.openWithSnapshotIndex(walDir, maxSegmentBytes, true, 3L))
                .isInstanceOf(CorruptedRecordException.class)
                .hasMessageContaining("Missing prefix segment");
    }

    @Test
    void truncatePrefixUpToLastIndexLeavesEmptyActiveSegmentAtNextIndex() throws IOException {
        Path walDir = tempDir.resolve("wal-full-compact");
        long maxSegmentBytes = 100L;

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            for (int i = 1; i <= 6; i++) {
                wal.append(entry(1L, i, String.format("entry---%08d", i)));
            }

            // Snapshot covers entire log through index 6; WAL compacts all entries and prepares for index 7
            wal.truncatePrefix(6L);

            assertThat(wal.segmentCount()).isEqualTo(1);
            assertThat(wal.firstIndex()).isZero();
            assertThat(wal.lastIndex()).isZero();
            assertThat(wal.read(6L)).isEmpty();
            assertThat(listWalFiles(walDir)).containsExactly("00000000000000000007.wal");

            LogEntry e7 = entry(2L, 7L, "post-snapshot-7");
            assertThat(wal.append(e7)).isEqualTo(7L);
            assertThat(wal.firstIndex()).isEqualTo(7L);
            assertThat(wal.lastIndex()).isEqualTo(7L);
            assertThat(wal.read(7L)).contains(e7);
        }
    }

    @Test
    void truncatePrefixValidatesBoundsAndIsNoOpBeforeFirstIndex() throws IOException {
        Path walDir = tempDir.resolve("wal-compact-bounds");
        try (SegmentedWal wal = SegmentedWal.open(walDir, 100L)) {
            assertThatThrownBy(() -> wal.truncatePrefix(0L))
                    .isInstanceOf(IllegalArgumentException.class);

            wal.append(entry(1L, 1L, "one"));
            wal.append(entry(1L, 2L, "two"));

            // Cannot compact beyond lastIndex
            assertThatThrownBy(() -> wal.truncatePrefix(3L))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void resetToIndexPreservesExistingSegmentsOnCreateFailureAndHandlesExistingBaseIndex() throws IOException {
        Path walDir = tempDir.resolve("wal-reset-safe");
        long maxSegmentBytes = 100L;

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            for (int i = 1; i <= 6; i++) {
                wal.append(entry(1L, i, String.format("entry---%08d", i)));
            }
            assertThat(wal.segmentCount()).isEqualTo(3);

            // Force LogSegment.open() for baseIndex=50 to fail with IOException by placing a directory there
            Path blockingDir = walDir.resolve(LogSegment.fileName(50L));
            Files.createDirectory(blockingDir);

            assertThatThrownBy(() -> wal.resetToIndex(50L))
                    .isInstanceOf(IOException.class);

            // WAL must still be completely intact (no 0-segment state or lost entries)
            assertThat(wal.segmentCount()).isEqualTo(3);
            assertThat(wal.firstIndex()).isEqualTo(1L);
            assertThat(wal.lastIndex()).isEqualTo(6L);
            assertThat(wal.read(1L)).isPresent();
            assertThat(wal.read(6L)).isPresent();

            Files.delete(blockingDir);

            // Resetting to a colliding existing baseIndex (3L) must truncate/reuse that segment cleanly
            wal.resetToIndex(3L);
            assertThat(wal.segmentCount()).isEqualTo(1);
            assertThat(wal.firstIndex()).isZero();
            assertThat(wal.lastIndex()).isZero();
            assertThat(listWalFiles(walDir)).containsExactly("00000000000000000003.wal");

            LogEntry e3 = entry(2L, 3L, "after-reset-3");
            assertThat(wal.append(e3)).isEqualTo(3L);
            assertThat(wal.read(3L)).contains(e3);
        }
    }

    private static LogEntry entry(long term, long index, String payload) {
        return new LogEntry(term, index, payload.getBytes(StandardCharsets.UTF_8));
    }

    private static List<String> listWalFiles(Path dir) throws IOException {
        try (Stream<Path> stream = Files.list(dir)) {
            return stream
                    .map(p -> p.getFileName().toString())
                    .filter(name -> name.endsWith(LogSegment.FILE_EXTENSION))
                    .sorted()
                    .toList();
        }
    }
}
