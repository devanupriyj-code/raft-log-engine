package com.raftlog.storage;

import com.raftlog.storage.CorruptedRecordException.Reason;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SegmentedWalTest {

    @TempDir
    Path tempDir;

    @Test
    void opensEmptyWalAndPersistsAppendsAcrossReopen() throws IOException {
        Path walDir = tempDir.resolve("node-1/wal");
        LogEntry e1 = entry(1L, 1L, "put a=1");
        LogEntry e2 = entry(1L, 2L, ""); // Raft leader no-op
        LogEntry e3 = entry(2L, 3L, "put b=2");

        try (WriteAheadLog wal = SegmentedWal.open(walDir)) {
            assertThat(Files.isDirectory(walDir)).isTrue();
            assertThat(wal.firstIndex()).isZero();
            assertThat(wal.lastIndex()).isZero();
            assertThat(wal.lastTerm()).isZero();
            assertThat(wal.read(1L)).isEmpty();
            assertThat(wal.readRange(1L, 5L)).isEmpty();

            assertThat(wal.append(e1)).isEqualTo(1L);
            assertThat(wal.append(e2)).isEqualTo(2L);
            assertThat(wal.append(e3)).isEqualTo(3L);

            assertThat(wal.firstIndex()).isEqualTo(1L);
            assertThat(wal.lastIndex()).isEqualTo(3L);
            assertThat(wal.lastTerm()).isEqualTo(2L);
            assertThat(wal.read(0L)).isEmpty();
            assertThat(wal.read(1L)).contains(e1);
            assertThat(wal.read(2L)).contains(e2);
            assertThat(wal.read(3L)).contains(e3);
            assertThat(wal.read(4L)).isEmpty();
            assertThat(wal.readRange(1L, 3L)).containsExactly(e1, e2, e3);
            assertThat(wal.readRange(2L, 10L)).containsExactly(e2, e3);
            assertThat(wal.readRange(3L, 2L)).isEmpty();
        }

        try (WriteAheadLog reopened = SegmentedWal.open(walDir)) {
            assertThat(reopened.firstIndex()).isEqualTo(1L);
            assertThat(reopened.lastIndex()).isEqualTo(3L);
            assertThat(reopened.lastTerm()).isEqualTo(2L);
            assertThat(reopened.readRange(1L, 3L)).containsExactly(e1, e2, e3);

            LogEntry e4 = entry(2L, 4L, "put c=3");
            assertThat(reopened.append(e4)).isEqualTo(4L);
            assertThat(reopened.read(4L)).contains(e4);
        }
    }

    @Test
    void enforcesContiguousIndexingAndAtomicBatchValidation() throws IOException {
        Path walDir = tempDir.resolve("wal");
        try (WriteAheadLog wal = SegmentedWal.open(walDir, 128L)) {
            assertThatThrownBy(() -> wal.append(entry(1L, 2L, "skipped-1")))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Non-contiguous");
            assertThat(wal.lastIndex()).isZero();

            // Bad batch fails before writing anything
            List<LogEntry> badBatch = List.of(
                    entry(1L, 1L, "ok"),
                    entry(1L, 3L, "gap")
            );
            assertThatThrownBy(() -> wal.appendBatch(badBatch))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Non-contiguous");
            assertThat(wal.lastIndex()).isZero();
            assertThat(wal.read(1L)).isEmpty();

            wal.append(entry(1L, 1L, "one"));
            assertThatThrownBy(() -> wal.append(entry(1L, 1L, "duplicate")))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void rollsOverSegmentsAndSupportsCrossSegmentReadsAndReopen() throws IOException {
        Path walDir = tempDir.resolve("wal");
        // Each entry is 24B overhead + 16B payload = 40B; cap at 100B => 2 entries per segment.
        long maxSegmentBytes = 100L;
        int totalEntries = 15;
        List<LogEntry> expected = new ArrayList<>(totalEntries);

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            for (int i = 1; i <= totalEntries; i++) {
                long term = (i <= 5) ? 1L : (i <= 10) ? 2L : 3L;
                LogEntry entry = entry(term, i, String.format("payload-%08d", i));
                expected.add(entry);
                assertThat(wal.append(entry)).isEqualTo(i);
            }

            assertThat(wal.segmentCount()).isEqualTo(8); // 7 segments of 2 + 1 segment of 1
            assertThat(wal.firstIndex()).isEqualTo(1L);
            assertThat(wal.lastIndex()).isEqualTo(totalEntries);
            assertThat(wal.lastTerm()).isEqualTo(3L);
            assertThat(listWalFiles(walDir)).containsExactly(
                    "00000000000000000001.wal",
                    "00000000000000000003.wal",
                    "00000000000000000005.wal",
                    "00000000000000000007.wal",
                    "00000000000000000009.wal",
                    "00000000000000000011.wal",
                    "00000000000000000013.wal",
                    "00000000000000000015.wal"
            );

            // Point reads across every segment boundary
            for (int i = 1; i <= totalEntries; i++) {
                assertThat(wal.read(i)).contains(expected.get(i - 1));
            }
            assertThat(wal.read(0L)).isEmpty();
            assertThat(wal.read(totalEntries + 1L)).isEmpty();

            // Cross-segment range reads
            assertThat(wal.readRange(1L, totalEntries)).containsExactlyElementsOf(expected);
            assertThat(wal.readRange(4L, 11L)).containsExactlyElementsOf(expected.subList(3, 11));
            assertThat(wal.readRange(14L, 100L)).containsExactlyElementsOf(expected.subList(13, 15));
        }

        // Reopen and verify all segments & continued rollover
        try (SegmentedWal reopened = SegmentedWal.open(walDir, maxSegmentBytes)) {
            assertThat(reopened.segmentCount()).isEqualTo(8);
            assertThat(reopened.firstIndex()).isEqualTo(1L);
            assertThat(reopened.lastIndex()).isEqualTo(totalEntries);
            assertThat(reopened.lastTerm()).isEqualTo(3L);
            assertThat(reopened.recoveredTruncatedBytes()).isZero();
            assertThat(reopened.readRange(1L, totalEntries)).containsExactlyElementsOf(expected);

            LogEntry e16 = entry(3L, 16L, "payload-00000016");
            LogEntry e17 = entry(4L, 17L, "payload-00000017");
            reopened.append(e16);
            reopened.append(e17);
            assertThat(reopened.segmentCount()).isEqualTo(9);
            assertThat(reopened.read(16L)).contains(e16);
            assertThat(reopened.read(17L)).contains(e17);
        }
    }

    @Test
    void allowsSingleEntryLargerThanMaxSegmentSizeInEmptySegment() throws IOException {
        Path walDir = tempDir.resolve("wal");
        long smallCap = 64L;
        LogEntry large = new LogEntry(1L, 1L, new byte[200]); // 224B > 64B
        LogEntry next = entry(1L, 2L, "small");

        try (SegmentedWal wal = SegmentedWal.open(walDir, smallCap)) {
            wal.append(large);
            assertThat(wal.segmentCount()).isEqualTo(1);
            assertThat(wal.read(1L)).contains(large);

            // Next entry must roll over into a second segment
            wal.append(next);
            assertThat(wal.segmentCount()).isEqualTo(2);
            assertThat(wal.read(2L)).contains(next);
        }
    }

    @Test
    void appendBatchRollsOverAcrossMultipleSegments() throws IOException {
        Path walDir = tempDir.resolve("wal");
        // 40B per entry, 90B cap => 2 entries per segment
        long maxSegmentBytes = 90L;
        List<LogEntry> batch = new ArrayList<>();
        for (int i = 1; i <= 7; i++) {
            batch.add(entry(2L, i, String.format("batch---%08d", i)));
        }

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            wal.appendBatch(List.of()); // empty batch is a no-op
            assertThat(wal.lastIndex()).isZero();

            wal.appendBatch(batch);
            assertThat(wal.segmentCount()).isEqualTo(4);
            assertThat(wal.firstIndex()).isEqualTo(1L);
            assertThat(wal.lastIndex()).isEqualTo(7L);
            assertThat(wal.lastTerm()).isEqualTo(2L);
            assertThat(wal.readRange(1L, 7L)).containsExactlyElementsOf(batch);
        }

        try (SegmentedWal reopened = SegmentedWal.open(walDir, maxSegmentBytes)) {
            assertThat(reopened.segmentCount()).isEqualTo(4);
            assertThat(reopened.readRange(1L, 7L)).containsExactlyElementsOf(batch);
        }
    }

    @Test
    void truncateSuffixDeletesLaterSegmentsAndAllowsNewLeaderAppends() throws IOException {
        Path walDir = tempDir.resolve("wal");
        // 40B per entry, 100B cap => segments: [1,2], [3,4], [5,6], [7,8]
        long maxSegmentBytes = 100L;
        List<LogEntry> initial = new ArrayList<>();
        for (int i = 1; i <= 8; i++) {
            long term = (i <= 3) ? 1L : 2L;
            initial.add(entry(term, i, String.format("entry---%08d", i)));
        }

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            wal.appendBatch(initial);
            assertThat(wal.segmentCount()).isEqualTo(4);

            // No-op when fromIndex > lastIndex
            wal.truncateSuffix(9L);
            assertThat(wal.lastIndex()).isEqualTo(8L);
            assertThat(wal.segmentCount()).isEqualTo(4);

            // Truncate mid-segment in segment 2 (fromIndex = 4): deletes [5,6] and [7,8], keeps [1,2] and [3]
            wal.truncateSuffix(4L);
            assertThat(wal.segmentCount()).isEqualTo(2);
            assertThat(wal.firstIndex()).isEqualTo(1L);
            assertThat(wal.lastIndex()).isEqualTo(3L);
            assertThat(wal.lastTerm()).isEqualTo(1L);
            assertThat(wal.read(4L)).isEmpty();
            assertThat(wal.readRange(1L, 8L)).containsExactlyElementsOf(initial.subList(0, 3));
            assertThat(listWalFiles(walDir)).containsExactly(
                    "00000000000000000001.wal",
                    "00000000000000000003.wal"
            );

            // Append diverged entries from new leader in term 3 (fills segment 2 and rolls over to segment 3)
            LogEntry new4 = entry(3L, 4L, "newlead-00000004");
            LogEntry new5 = entry(3L, 5L, "newlead-00000005");
            wal.append(new4);
            wal.append(new5);
            assertThat(wal.segmentCount()).isEqualTo(3);
            assertThat(wal.lastIndex()).isEqualTo(5L);
            assertThat(wal.lastTerm()).isEqualTo(3L);
            assertThat(wal.readRange(1L, 5L)).containsExactly(
                    initial.get(0), initial.get(1), initial.get(2), new4, new5
            );
        }

        try (SegmentedWal reopened = SegmentedWal.open(walDir, maxSegmentBytes)) {
            assertThat(reopened.segmentCount()).isEqualTo(3);
            assertThat(reopened.lastIndex()).isEqualTo(5L);
            assertThat(reopened.lastTerm()).isEqualTo(3L);
            assertThat(reopened.read(4L)).contains(entry(3L, 4L, "newlead-00000004"));
            assertThat(reopened.read(5L)).contains(entry(3L, 5L, "newlead-00000005"));
        }
    }

    @Test
    void truncateSuffixAtExactSegmentBoundaryDeletesTargetSegmentAndResumesAppends() throws IOException {
        Path walDir = tempDir.resolve("wal");
        // Segments: [1,2], [3,4], [5,6]
        long maxSegmentBytes = 100L;
        List<LogEntry> entries = new ArrayList<>();
        for (int i = 1; i <= 6; i++) {
            entries.add(entry(i <= 2 ? 1L : 2L, i, String.format("entry---%08d", i)));
        }

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            wal.appendBatch(entries);
            assertThat(wal.segmentCount()).isEqualTo(3);

            // Truncate exactly at segment 2's baseIndex (3)
            wal.truncateSuffix(3L);
            assertThat(wal.segmentCount()).isEqualTo(1);
            assertThat(wal.firstIndex()).isEqualTo(1L);
            assertThat(wal.lastIndex()).isEqualTo(2L);
            assertThat(wal.lastTerm()).isEqualTo(1L);
            assertThat(listWalFiles(walDir)).containsExactly("00000000000000000001.wal");

            // Next append rolls cleanly into a fresh segment starting at index 3
            LogEntry new3 = entry(3L, 3L, "newlead-00000003");
            wal.append(new3);
            assertThat(wal.lastIndex()).isEqualTo(3L);
            assertThat(wal.lastTerm()).isEqualTo(3L);
            assertThat(wal.read(3L)).contains(new3);
        }
    }

    @Test
    void truncateSuffixFromFirstIndexEmptiesEntireWalAndAllowsFreshAppends() throws IOException {
        Path walDir = tempDir.resolve("wal");
        long maxSegmentBytes = 100L;

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            for (int i = 1; i <= 6; i++) {
                wal.append(entry(1L, i, String.format("entry---%08d", i)));
            }
            assertThat(wal.segmentCount()).isEqualTo(3);

            wal.truncateSuffix(1L);
            assertThat(wal.segmentCount()).isEqualTo(1);
            assertThat(wal.firstIndex()).isZero();
            assertThat(wal.lastIndex()).isZero();
            assertThat(wal.lastTerm()).isZero();
            assertThat(wal.read(1L)).isEmpty();
            assertThat(listWalFiles(walDir)).containsExactly("00000000000000000001.wal");

            // Reject invalid fromIndex < 1
            assertThatThrownBy(() -> wal.truncateSuffix(0L))
                    .isInstanceOf(IllegalArgumentException.class);
        }

        try (SegmentedWal reopened = SegmentedWal.open(walDir, maxSegmentBytes)) {
            assertThat(reopened.firstIndex()).isZero();
            assertThat(reopened.lastIndex()).isZero();
            assertThat(reopened.lastTerm()).isZero();

            LogEntry fresh = entry(5L, 1L, "fresh-start");
            assertThat(reopened.append(fresh)).isEqualTo(1L);
            assertThat(reopened.firstIndex()).isEqualTo(1L);
            assertThat(reopened.lastIndex()).isEqualTo(1L);
            assertThat(reopened.lastTerm()).isEqualTo(5L);
            assertThat(reopened.read(1L)).contains(fresh);
        }
    }

    @Test
    void recoversFromTornTailInFinalSegmentWhilePreservingSealedSegments() throws IOException {
        Path walDir = tempDir.resolve("wal");
        long maxSegmentBytes = 100L;
        List<LogEntry> entries = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            entries.add(entry(1L, i, String.format("entry---%08d", i)));
        }

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            wal.appendBatch(entries);
            assertThat(wal.segmentCount()).isEqualTo(3);
        }

        // Simulate crash mid-write on final segment (00000000000000000005.wal)
        Path lastSegment = walDir.resolve(LogSegment.fileName(5L));
        ByteBuffer partialSixth = RecordCodec.encode(entry(1L, 6L, "torn-record-payload"));
        byte[] truncatedBytes = new byte[partialSixth.remaining() - 7];
        partialSixth.get(truncatedBytes);
        appendRawBytes(lastSegment, truncatedBytes);

        try (SegmentedWal recovered = SegmentedWal.open(walDir, maxSegmentBytes)) {
            assertThat(recovered.recoveredTruncatedBytes()).isEqualTo(truncatedBytes.length);
            assertThat(recovered.segmentCount()).isEqualTo(3);
            assertThat(recovered.lastIndex()).isEqualTo(5L);
            assertThat(recovered.readRange(1L, 5L)).containsExactlyElementsOf(entries);

            LogEntry e6 = entry(2L, 6L, "clean-after-crash");
            recovered.append(e6);
            assertThat(recovered.read(6L)).contains(e6);
        }
    }

    @Test
    void recoversCleanlyWhenTrailingSegmentIsEmptyAfterRolloverCrash() throws IOException {
        Path walDir = tempDir.resolve("wal");
        long maxSegmentBytes = 100L;
        LogEntry e1 = entry(1L, 1L, "entry---00000001");
        LogEntry e2 = entry(2L, 2L, "entry---00000002");

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            wal.appendBatch(List.of(e1, e2));
            assertThat(wal.segmentCount()).isEqualTo(1);
        }

        // Simulate crash right after creating the rolled-over segment file at baseIndex=3 before writing
        Files.createFile(walDir.resolve(LogSegment.fileName(3L)));

        try (SegmentedWal recovered = SegmentedWal.open(walDir, maxSegmentBytes)) {
            assertThat(recovered.firstIndex()).isEqualTo(1L);
            assertThat(recovered.lastIndex()).isEqualTo(2L);
            assertThat(recovered.lastTerm()).isEqualTo(2L);
            assertThat(recovered.readRange(1L, 2L)).containsExactly(e1, e2);

            LogEntry e3 = entry(2L, 3L, "entry---00000003");
            recovered.append(e3);
            assertThat(recovered.lastIndex()).isEqualTo(3L);
            assertThat(recovered.read(3L)).contains(e3);
        }
    }

    @Test
    void failsFastOnCorruptionInSealedSegment() throws IOException {
        Path walDir = tempDir.resolve("wal");
        long maxSegmentBytes = 100L;

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            for (int i = 1; i <= 5; i++) {
                wal.append(entry(1L, i, String.format("entry---%08d", i)));
            }
            assertThat(wal.segmentCount()).isEqualTo(3);
        }

        // Corrupt a byte in the first (sealed) segment
        Path firstSegment = walDir.resolve(LogSegment.fileName(1L));
        flipByte(firstSegment, Files.size(firstSegment) - 1);

        assertThatThrownBy(() -> SegmentedWal.open(walDir, maxSegmentBytes))
                .isInstanceOf(CorruptedRecordException.class)
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.CRC_MISMATCH);
    }

    @Test
    void failsFastOnIndexGapBetweenSegments() throws IOException {
        Path walDir = tempDir.resolve("wal");
        long maxSegmentBytes = 100L;

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            for (int i = 1; i <= 6; i++) {
                wal.append(entry(1L, i, String.format("entry---%08d", i)));
            }
            assertThat(wal.segmentCount()).isEqualTo(3);
        }

        // Delete the middle segment [3,4], creating a gap between [1,2] and [5,6]
        Files.delete(walDir.resolve(LogSegment.fileName(3L)));

        assertThatThrownBy(() -> SegmentedWal.open(walDir, maxSegmentBytes))
                .isInstanceOf(CorruptedRecordException.class)
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.INVALID_METADATA);
    }

    @Test
    void ignoresNonWalFilesAndRejectsMalformedWalFilenames() throws IOException {
        Path walDir = tempDir.resolve("wal");
        Files.createDirectories(walDir);
        Files.writeString(walDir.resolve("README.txt"), "unrelated metadata");

        try (SegmentedWal wal = SegmentedWal.open(walDir)) {
            wal.append(entry(1L, 1L, "ok"));
            assertThat(wal.lastIndex()).isEqualTo(1L);
        }

        // Malformed .wal file in the directory must fail fast on open
        Files.createFile(walDir.resolve("corrupt-name.wal"));
        assertThatThrownBy(() -> SegmentedWal.open(walDir))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void handlesConcurrentReadersAndWriterSafely() throws Exception {
        Path walDir = tempDir.resolve("wal");
        int totalEntries = 200;
        AtomicBoolean writerDone = new AtomicBoolean(false);

        try (SegmentedWal wal = SegmentedWal.open(walDir, 512L);
             ExecutorService pool = Executors.newFixedThreadPool(4)) {

            Future<?> writer = pool.submit((Callable<Void>) () -> {
                try {
                    for (int i = 1; i <= totalEntries; i++) {
                        wal.append(entry(1L, i, "val-" + i));
                    }
                } finally {
                    writerDone.set(true);
                }
                return null;
            });

            List<Future<?>> readers = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                readers.add(pool.submit((Callable<Void>) () -> {
                    while (true) {
                        long last = wal.lastIndex();
                        if (last > 0) {
                            Optional<LogEntry> found = wal.read(last);
                            assertThat(found).isPresent();
                            assertThat(found.orElseThrow().index()).isEqualTo(last);
                        }
                        if (last == totalEntries || writerDone.get()) {
                            break;
                        }
                    }
                    return null;
                }));
            }

            writer.get();
            for (Future<?> reader : readers) {
                reader.get();
            }

            assertThat(wal.lastIndex()).isEqualTo(totalEntries);
            assertThat(wal.readRange(1L, totalEntries)).hasSize(totalEntries);
        }
    }

    @Test
    void rejectsInvalidConfigAndOperationsAfterClose() throws IOException {
        assertThatThrownBy(() -> SegmentedWal.open(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> SegmentedWal.open(tempDir.resolve("wal"), 0L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SegmentedWal.open(tempDir.resolve("wal"), -10L))
                .isInstanceOf(IllegalArgumentException.class);

        SegmentedWal wal = SegmentedWal.open(tempDir.resolve("wal-close"));
        wal.close();
        wal.close(); // idempotent

        assertThatThrownBy(() -> wal.append(entry(1L, 1L, "x")))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> wal.read(1L))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> wal.truncateSuffix(1L))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void preventsConcurrentOpenOnSameDirectoryAndReleasesLockOnClose() throws IOException {
        Path walDir = tempDir.resolve("locked-wal");
        LogEntry e1 = entry(1L, 1L, "locked-write");

        try (SegmentedWal first = SegmentedWal.open(walDir)) {
            assertThat(Files.exists(walDir.resolve(SegmentedWal.LOCK_FILE_NAME))).isTrue();

            assertThatThrownBy(() -> SegmentedWal.open(walDir))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("already locked");

            first.append(e1);
        }

        // Once closed, reopening the same directory must succeed cleanly
        try (SegmentedWal reopened = SegmentedWal.open(walDir)) {
            assertThat(reopened.read(1L)).contains(e1);
        }
    }

    @Test
    void releasesDirectoryLockWhenOpenFails() throws IOException {
        Path walDir = tempDir.resolve("failed-open-lock");
        Files.createDirectories(walDir);
        Path badFile = walDir.resolve("malformed.wal");
        Files.createFile(badFile);

        assertThatThrownBy(() -> SegmentedWal.open(walDir))
                .isInstanceOf(IllegalArgumentException.class);

        // Removing the malformed file allows open() to succeed, proving LOCK was released
        Files.delete(badFile);
        try (SegmentedWal wal = SegmentedWal.open(walDir)) {
            assertThat(wal.append(entry(1L, 1L, "recovered-after-failed-open"))).isEqualTo(1L);
        }
    }

    @Test
    void failsFastWhenInitialPrefixSegmentIsMissing() throws IOException {
        Path walDir = tempDir.resolve("missing-prefix");
        long maxSegmentBytes = 100L;
        List<LogEntry> seeded = new ArrayList<>();
        for (int i = 1; i <= 6; i++) {
            seeded.add(entry(1L, i, String.format("entry---%08d", i)));
        }

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            wal.appendBatch(seeded);
            assertThat(wal.segmentCount()).isEqualTo(3);
        }

        // Delete the first segment [1,2], leaving [3,4] and [5,6]
        Files.delete(walDir.resolve(LogSegment.fileName(1L)));

        // Default open expects baseIndex == 1 and must fail fast
        assertThatThrownBy(() -> SegmentedWal.open(walDir, maxSegmentBytes))
                .isInstanceOf(CorruptedRecordException.class)
                .hasMessageContaining("Missing prefix segment")
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.INVALID_METADATA);

        // Invalid expectedFirstIndex (< 1) must be rejected
        assertThatThrownBy(() -> SegmentedWal.open(walDir, maxSegmentBytes, true, 0L))
                .isInstanceOf(IllegalArgumentException.class);

        // Explicitly authorizing baseIndex == 3 (e.g., post-snapshot boundary) succeeds and proves LOCK was released
        try (SegmentedWal reopened = SegmentedWal.open(walDir, maxSegmentBytes, true, 3L)) {
            assertThat(reopened.firstIndex()).isEqualTo(3L);
            assertThat(reopened.lastIndex()).isEqualTo(6L);
            assertThat(reopened.read(2L)).isEmpty();
            assertThat(reopened.readRange(3L, 6L)).containsExactlyElementsOf(seeded.subList(2, 6));
        }
    }

    @Test
    void appendBatchRollsBackEarlierSegmentsWhenLaterRolloverFails() throws IOException {
        Path walDir = tempDir.resolve("wal-atomic-batch");
        // 40B per entry, 100B cap => 2 entries per segment ([1,2], [3,4], [5,6])
        long maxSegmentBytes = 100L;
        LogEntry e1 = entry(1L, 1L, "entry---00000001");
        List<LogEntry> batch = List.of(
                entry(1L, 2L, "entry---00000002"),
                entry(1L, 3L, "entry---00000003"),
                entry(1L, 4L, "entry---00000004"),
                entry(1L, 5L, "entry---00000005"),
                entry(1L, 6L, "entry---00000006")
        );

        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            wal.append(e1);
            assertThat(wal.segmentCount()).isEqualTo(1);

            // Block creation of segment 3 (baseIndex=5) so chunk 1 (index 2) and chunk 2 (indices 3..4)
            // succeed before chunk 3 rollover throws IOException.
            Path blockingDir = walDir.resolve(LogSegment.fileName(5L));
            Files.createDirectory(blockingDir);

            assertThatThrownBy(() -> wal.appendBatch(batch))
                    .isInstanceOf(IOException.class);

            // Entire multi-segment batch must be rolled back cleanly back to index 1
            assertThat(wal.segmentCount()).isEqualTo(1);
            assertThat(wal.lastIndex()).isEqualTo(1L);
            assertThat(wal.read(1L)).contains(e1);
            assertThat(wal.read(2L)).isEmpty();
            assertThat(wal.read(3L)).isEmpty();
            assertThat(Files.exists(walDir.resolve(LogSegment.fileName(3L)))).isFalse();

            // Once obstruction is removed, re-running the exact same batch succeeds cleanly
            Files.delete(blockingDir);
            wal.appendBatch(batch);
            assertThat(wal.segmentCount()).isEqualTo(3);
            assertThat(wal.lastIndex()).isEqualTo(6L);
            assertThat(wal.readRange(1L, 6L)).containsExactly(
                    e1, batch.get(0), batch.get(1), batch.get(2), batch.get(3), batch.get(4));
        }

        try (SegmentedWal reopened = SegmentedWal.open(walDir, maxSegmentBytes)) {
            assertThat(reopened.lastIndex()).isEqualTo(6L);
            assertThat(reopened.segmentCount()).isEqualTo(3);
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

    private static void appendRawBytes(Path path, byte[] bytes) throws IOException {
        try (FileChannel ch = FileChannel.open(path, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) {
                ch.write(buf);
            }
            ch.force(true);
        }
    }

    private static void flipByte(Path path, long offset) throws IOException {
        try (FileChannel ch = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            ByteBuffer one = ByteBuffer.allocate(1);
            ch.read(one, offset);
            one.flip();
            byte flipped = (byte) (one.get() ^ 0xFF);
            one.clear();
            one.put(flipped);
            one.flip();
            ch.write(one, offset);
            ch.force(true);
        }
    }
}
