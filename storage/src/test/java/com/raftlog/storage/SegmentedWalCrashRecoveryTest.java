package com.raftlog.storage;

import com.raftlog.storage.CorruptedRecordException.Reason;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Milestone 1.4 crash-simulation and recovery test suite for {@link SegmentedWal}.
 *
 * <p>Simulates power-loss and process-crash artifacts (partial headers, partial payloads,
 * zero-filled tails, bit-flips, rollover crashes, and repeated crash/restart/truncation loops)
 * to verify durability invariants and fail-fast corruption detection.
 */
class SegmentedWalCrashRecoveryTest {

    @TempDir
    Path tempDir;

    @Test
    void recoversFromEveryPossibleByteCutInTornTailWrite() throws IOException {
        LogEntry uncommitted = entry(3L, 6L, "uncommitted-crash-payload");
        ByteBuffer fullFrame = RecordCodec.encode(uncommitted);
        byte[] frameBytes = new byte[fullFrame.remaining()];
        fullFrame.get(frameBytes);

        // Test every single partial length: 1..7 (torn header), 8..23 (torn metadata), 24..N-1 (torn payload)
        for (int cut = 1; cut < frameBytes.length; cut++) {
            Path walDir = tempDir.resolve("cut-" + cut);
            long maxSegmentBytes = 100L;
            List<LogEntry> committed = seedEntries(walDir, maxSegmentBytes, 5);
            Path lastSegPath = findLastWalFile(walDir);
            long validSize = Files.size(lastSegPath);

            byte[] partial = new byte[cut];
            System.arraycopy(frameBytes, 0, partial, 0, cut);
            appendRawBytes(lastSegPath, partial);

            try (SegmentedWal recovered = SegmentedWal.open(walDir, maxSegmentBytes)) {
                assertThat(recovered.recoveredTruncatedBytes())
                        .as("cut=%d truncated bytes", cut)
                        .isEqualTo(cut);
                assertThat(Files.size(lastSegPath)).isEqualTo(validSize);
                assertThat(recovered.lastIndex()).isEqualTo(5L);
                assertThat(recovered.readRange(1L, 5L)).containsExactlyElementsOf(committed);

                // Verify WAL remains cleanly writable after recovery
                LogEntry afterCrash = entry(3L, 6L, "clean-post-crash-" + cut);
                recovered.append(afterCrash);
                assertThat(recovered.read(6L)).contains(afterCrash);
            }

            // Reopen again to confirm recovery and subsequent write persisted cleanly
            try (SegmentedWal reopened = SegmentedWal.open(walDir, maxSegmentBytes)) {
                assertThat(reopened.recoveredTruncatedBytes()).isZero();
                assertThat(reopened.lastIndex()).isEqualTo(6L);
                assertThat(reopened.read(6L)).contains(entry(3L, 6L, "clean-post-crash-" + cut));
            }
        }
    }

    @Test
    void recoversFromSingleBitFlipAtAnyCrcMetadataOrPayloadOffsetInFinalFrame() throws IOException {
        LogEntry uncommitted = entry(2L, 6L, "final-frame-payload");
        int frameSize = RecordCodec.encodedSize(uncommitted);

        // Offsets 4..frameSize-1 cover CRC32, term, index, and payload bytes of the final frame.
        for (int offsetInFrame = 4; offsetInFrame < frameSize; offsetInFrame++) {
            Path walDir = tempDir.resolve("bitflip-" + offsetInFrame);
            long maxSegmentBytes = 100L;
            List<LogEntry> committed = seedEntries(walDir, maxSegmentBytes, 5);
            Path lastSegPath = findLastWalFile(walDir);
            long sizeBeforeFinal = Files.size(lastSegPath);

            // Append full final frame directly, then flip one bit to simulate torn/corrupt flush
            ByteBuffer encoded = RecordCodec.encode(uncommitted);
            byte[] raw = new byte[encoded.remaining()];
            encoded.get(raw);
            appendRawBytes(lastSegPath, raw);
            flipBit(lastSegPath, sizeBeforeFinal + offsetInFrame);

            try (SegmentedWal recovered = SegmentedWal.open(walDir, maxSegmentBytes)) {
                assertThat(recovered.recoveredTruncatedBytes())
                        .as("offsetInFrame=%d", offsetInFrame)
                        .isEqualTo(frameSize);
                assertThat(Files.size(lastSegPath)).isEqualTo(sizeBeforeFinal);
                assertThat(recovered.lastIndex()).isEqualTo(5L);
                assertThat(recovered.readRange(1L, 5L)).containsExactlyElementsOf(committed);
            }
        }
    }

    @ParameterizedTest(name = "recovers from trailing zero-filled tail of {0} bytes")
    @ValueSource(ints = {1, 4, 8, 24, 64, 512})
    void recoversFromZeroFilledTailAfterFilesystemCrash(int zeroBytes) throws IOException {
        Path walDir = tempDir.resolve("zeros-" + zeroBytes);
        long maxSegmentBytes = 100L;
        List<LogEntry> committed = seedEntries(walDir, maxSegmentBytes, 5);
        Path lastSegPath = findLastWalFile(walDir);
        long validSize = Files.size(lastSegPath);

        appendRawBytes(lastSegPath, new byte[zeroBytes]);

        try (SegmentedWal recovered = SegmentedWal.open(walDir, maxSegmentBytes)) {
            assertThat(recovered.recoveredTruncatedBytes()).isEqualTo(zeroBytes);
            assertThat(Files.size(lastSegPath)).isEqualTo(validSize);
            assertThat(recovered.lastIndex()).isEqualTo(5L);
            assertThat(recovered.readRange(1L, 5L)).containsExactlyElementsOf(committed);

            LogEntry next = entry(2L, 6L, "after-zero-tail");
            recovered.append(next);
            assertThat(recovered.read(6L)).contains(next);
        }
    }

    @ParameterizedTest(name = "recovers from invalid trailing length header {0}")
    @ValueSource(ints = {-1, 0, 15, RecordCodec.MAX_BODY_LENGTH + 1, Integer.MAX_VALUE})
    void recoversFromCorruptTrailingLengthHeaderInActiveSegment(int badLength) throws IOException {
        Path walDir = tempDir.resolve("badlen-" + badLength);
        long maxSegmentBytes = 100L;
        List<LogEntry> committed = seedEntries(walDir, maxSegmentBytes, 5);
        Path lastSegPath = findLastWalFile(walDir);
        long validSize = Files.size(lastSegPath);

        ByteBuffer garbage = ByteBuffer.allocate(32).order(ByteOrder.BIG_ENDIAN);
        garbage.putInt(badLength);
        garbage.putInt(0xDEADBEEF);
        for (int i = 8; i < 32; i++) {
            garbage.put((byte) i);
        }
        appendRawBytes(lastSegPath, garbage.array());

        try (SegmentedWal recovered = SegmentedWal.open(walDir, maxSegmentBytes)) {
            assertThat(recovered.recoveredTruncatedBytes()).isEqualTo(32L);
            assertThat(Files.size(lastSegPath)).isEqualTo(validSize);
            assertThat(recovered.readRange(1L, 5L)).containsExactlyElementsOf(committed);
        }
    }

    @Test
    void recoversFromTornFirstRecordInEmptyWal() throws IOException {
        Path walDir = tempDir.resolve("torn-first-entry");
        Files.createDirectories(walDir);
        Path seg1 = walDir.resolve(LogSegment.fileName(1L));

        ByteBuffer encoded = RecordCodec.encode(entry(1L, 1L, "interrupted-very-first-write"));
        byte[] partial = new byte[15]; // partial header + metadata
        encoded.get(partial);
        appendRawBytes(seg1, partial);

        try (SegmentedWal recovered = SegmentedWal.open(walDir, 128L)) {
            assertThat(recovered.recoveredTruncatedBytes()).isEqualTo(15L);
            assertThat(recovered.firstIndex()).isZero();
            assertThat(recovered.lastIndex()).isZero();
            assertThat(recovered.lastTerm()).isZero();
            assertThat(Files.size(seg1)).isZero();

            LogEntry e1 = entry(1L, 1L, "first-clean-entry");
            recovered.append(e1);
            assertThat(recovered.firstIndex()).isEqualTo(1L);
            assertThat(recovered.lastIndex()).isEqualTo(1L);
            assertThat(recovered.read(1L)).contains(e1);
        }
    }

    @Test
    void recoversFromTornFirstRecordInNewlyRolledOverSegment() throws IOException {
        Path walDir = tempDir.resolve("torn-after-rollover");
        long maxSegmentBytes = 100L;
        List<LogEntry> committed = seedEntries(walDir, maxSegmentBytes, 4); // segments [1,2], [3,4]

        // Simulate rollover creating 00000000000000000005.wal followed by crash mid-write of index 5
        Path seg5 = walDir.resolve(LogSegment.fileName(5L));
        ByteBuffer encoded5 = RecordCodec.encode(entry(2L, 5L, "torn-first-in-new-segment"));
        byte[] partial = new byte[encoded5.remaining() - 6];
        encoded5.get(partial);
        appendRawBytes(seg5, partial);

        try (SegmentedWal recovered = SegmentedWal.open(walDir, maxSegmentBytes)) {
            assertThat(recovered.recoveredTruncatedBytes()).isEqualTo(partial.length);
            assertThat(recovered.segmentCount()).isEqualTo(3);
            assertThat(recovered.firstIndex()).isEqualTo(1L);
            assertThat(recovered.lastIndex()).isEqualTo(4L);
            assertThat(recovered.lastTerm()).isEqualTo(committed.getLast().term());
            assertThat(Files.size(seg5)).isZero();
            assertThat(recovered.readRange(1L, 4L)).containsExactlyElementsOf(committed);

            LogEntry clean5 = entry(3L, 5L, "clean-index-five");
            recovered.append(clean5);
            assertThat(recovered.lastIndex()).isEqualTo(5L);
            assertThat(recovered.lastTerm()).isEqualTo(3L);
            assertThat(recovered.read(5L)).contains(clean5);
        }
    }

    @Test
    void failsFastOnTrailingGarbageOrBitFlipInAnySealedSegment() throws IOException {
        Path walDirA = tempDir.resolve("sealed-garbage");
        long maxSegmentBytes = 100L;
        seedEntries(walDirA, maxSegmentBytes, 6); // 3 segments: [1,2], [3,4], [5,6]

        // Trailing garbage in sealed segment 2 must fail fast (never truncate sealed history)
        appendRawBytes(walDirA.resolve(LogSegment.fileName(3L)), new byte[]{0x01, 0x02, 0x03});
        assertThatThrownBy(() -> SegmentedWal.open(walDirA, maxSegmentBytes))
                .isInstanceOf(CorruptedRecordException.class)
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.TRUNCATED_HEADER);

        // Bit-flip in sealed segment 1's payload must fail fast
        Path walDirB = tempDir.resolve("sealed-bitflip");
        seedEntries(walDirB, maxSegmentBytes, 6);
        Path seg1 = walDirB.resolve(LogSegment.fileName(1L));
        flipBit(seg1, 25L);
        assertThatThrownBy(() -> SegmentedWal.open(walDirB, maxSegmentBytes))
                .isInstanceOf(CorruptedRecordException.class)
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.CRC_MISMATCH);
    }

    @Test
    void failsFastOnMidSegmentBitFlipInActiveSegment() throws IOException {
        Path walDir = tempDir.resolve("active-mid-bitflip");
        long maxSegmentBytes = 512L; // Keep all 5 entries in one active segment
        seedEntries(walDir, maxSegmentBytes, 5);

        // Flip a bit in record #2 (middle of active segment, followed by valid records #3-#5)
        Path seg1 = walDir.resolve(LogSegment.fileName(1L));
        int firstRecordSize = RecordCodec.encodedSize(entry(1L, 1L, "entry---00000001"));
        flipBit(seg1, firstRecordSize + 10L); // inside record #2's metadata

        assertThatThrownBy(() -> SegmentedWal.open(walDir, maxSegmentBytes))
                .isInstanceOf(CorruptedRecordException.class)
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.CRC_MISMATCH);
    }

    @Test
    void recoveryIsIdempotentAcrossRepeatedReopens() throws IOException {
        Path walDir = tempDir.resolve("idempotent");
        long maxSegmentBytes = 100L;
        List<LogEntry> committed = seedEntries(walDir, maxSegmentBytes, 5);

        appendRawBytes(findLastWalFile(walDir), new byte[]{0, 0, 0, 40, 1, 2, 3, 4, 5});

        try (SegmentedWal firstRecovery = SegmentedWal.open(walDir, maxSegmentBytes)) {
            assertThat(firstRecovery.recoveredTruncatedBytes()).isEqualTo(9L);
            assertThat(firstRecovery.readRange(1L, 5L)).containsExactlyElementsOf(committed);
        }

        // Second open without any writes must report 0 truncated bytes and identical state
        try (SegmentedWal secondOpen = SegmentedWal.open(walDir, maxSegmentBytes)) {
            assertThat(secondOpen.recoveredTruncatedBytes()).isZero();
            assertThat(secondOpen.lastIndex()).isEqualTo(5L);
            assertThat(secondOpen.readRange(1L, 5L)).containsExactlyElementsOf(committed);
        }
    }

    @Test
    void survivesDeterministicMultiCycleCrashTruncateAndRestartLoop() throws IOException {
        Path walDir = tempDir.resolve("chaos-restart-loop");
        long maxSegmentBytes = 160L;
        Random rng = new Random(2026_0104L);
        List<LogEntry> model = new ArrayList<>();
        long currentTerm = 1L;

        for (int cycle = 0; cycle < 40; cycle++) {
            try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
                verifyMatchesModel(wal, model, rng);

                int ops = 1 + rng.nextInt(6);
                for (int op = 0; op < ops; op++) {
                    int action = rng.nextInt(10);
                    if (action < 4) {
                        // Single append
                        if (rng.nextInt(5) == 0) {
                            currentTerm++;
                        }
                        long nextIndex = model.size() + 1L;
                        LogEntry entry = randomEntry(rng, currentTerm, nextIndex);
                        wal.append(entry);
                        model.add(entry);
                    } else if (action < 8) {
                        // Batch append (1..5 entries)
                        int batchSize = 1 + rng.nextInt(5);
                        List<LogEntry> batch = new ArrayList<>(batchSize);
                        for (int b = 0; b < batchSize; b++) {
                            if (rng.nextInt(8) == 0) {
                                currentTerm++;
                            }
                            long nextIndex = model.size() + 1L + b;
                            batch.add(randomEntry(rng, currentTerm, nextIndex));
                        }
                        wal.appendBatch(batch);
                        model.addAll(batch);
                    } else if (!model.isEmpty()) {
                        // Raft conflict suffix truncation (including occasional full truncation to 1)
                        long truncateFrom = (rng.nextInt(6) == 0)
                                ? 1L
                                : 1L + rng.nextInt(model.size());
                        wal.truncateSuffix(truncateFrom);
                        model.subList((int) (truncateFrom - 1), model.size()).clear();
                        currentTerm++;
                    }
                }

                verifyMatchesModel(wal, model, rng);
            }

            // Inject a crash artifact on disk between restarts
            injectCrashArtifact(walDir, model, currentTerm, rng);
        }

        // Final recovery and full integrity verification
        try (SegmentedWal finalWal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            verifyMatchesModel(finalWal, model, rng);
        }
    }

    private static void verifyMatchesModel(SegmentedWal wal, List<LogEntry> model, Random rng)
            throws IOException {
        if (model.isEmpty()) {
            assertThat(wal.firstIndex()).isZero();
            assertThat(wal.lastIndex()).isZero();
            assertThat(wal.lastTerm()).isZero();
            assertThat(wal.read(1L)).isEmpty();
            assertThat(wal.readRange(1L, 10L)).isEmpty();
            return;
        }

        assertThat(wal.firstIndex()).isEqualTo(1L);
        assertThat(wal.lastIndex()).isEqualTo(model.size());
        assertThat(wal.lastTerm()).isEqualTo(model.getLast().term());
        assertThat(wal.readRange(1L, model.size())).containsExactlyElementsOf(model);

        // Spot-check random point reads
        for (int i = 0; i < 5; i++) {
            int idx = 1 + rng.nextInt(model.size());
            assertThat(wal.read(idx)).contains(model.get(idx - 1));
        }
        assertThat(wal.read(model.size() + 1L)).isEmpty();
    }

    private static void injectCrashArtifact(
            Path walDir, List<LogEntry> model, long currentTerm, Random rng) throws IOException {
        Path lastSeg = findLastWalFile(walDir);
        long nextIndex = model.size() + 1L;
        int mode = rng.nextInt(6);

        switch (mode) {
            case 0 -> {
                // Clean shutdown (no corruption)
            }
            case 1 -> {
                // Torn header (1..7 bytes)
                byte[] partialHeader = new byte[1 + rng.nextInt(RecordCodec.PREFIX_SIZE - 1)];
                rng.nextBytes(partialHeader);
                appendRawBytes(lastSeg, partialHeader);
            }
            case 2 -> {
                // Torn body of an uncommitted next frame
                LogEntry next = randomEntry(rng, currentTerm, nextIndex);
                ByteBuffer encoded = RecordCodec.encode(next);
                int cut = RecordCodec.PREFIX_SIZE + rng.nextInt(encoded.remaining() - RecordCodec.PREFIX_SIZE);
                byte[] partial = new byte[cut];
                encoded.get(partial);
                appendRawBytes(lastSeg, partial);
            }
            case 3 -> {
                // Zero-filled tail blocks
                appendRawBytes(lastSeg, new byte[1 + rng.nextInt(64)]);
            }
            case 4 -> {
                // Full uncommitted frame with a corrupted bit in CRC/metadata/payload
                LogEntry next = randomEntry(rng, currentTerm, nextIndex);
                ByteBuffer encoded = RecordCodec.encode(next);
                byte[] raw = new byte[encoded.remaining()];
                encoded.get(raw);
                int bitOffset = 4 + rng.nextInt(raw.length - 4);
                raw[bitOffset] ^= 0x01;
                appendRawBytes(lastSeg, raw);
            }
            case 5 -> {
                // Empty rolled-over segment created right before crash (only if last segment is non-empty)
                if (!model.isEmpty() && Files.size(lastSeg) > 0) {
                    Path nextSeg = walDir.resolve(LogSegment.fileName(nextIndex));
                    if (!Files.exists(nextSeg)) {
                        Files.createFile(nextSeg);
                    }
                }
            }
            default -> throw new AssertionError("Unexpected mode: " + mode);
        }
    }

    private static List<LogEntry> seedEntries(Path walDir, long maxSegmentBytes, int count)
            throws IOException {
        List<LogEntry> entries = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            long term = (i <= 2) ? 1L : 2L;
            entries.add(entry(term, i, String.format("entry---%08d", i)));
        }
        try (SegmentedWal wal = SegmentedWal.open(walDir, maxSegmentBytes)) {
            wal.appendBatch(entries);
        }
        return entries;
    }

    private static LogEntry randomEntry(Random rng, long term, long index) {
        int payloadLen = (rng.nextInt(6) == 0) ? 0 : (1 + rng.nextInt(48));
        byte[] payload = new byte[payloadLen];
        rng.nextBytes(payload);
        return new LogEntry(term, index, payload);
    }

    private static LogEntry entry(long term, long index, String payload) {
        return new LogEntry(term, index, payload.getBytes(StandardCharsets.UTF_8));
    }

    private static Path findLastWalFile(Path walDir) throws IOException {
        try (Stream<Path> stream = Files.list(walDir)) {
            return stream
                    .filter(p -> p.getFileName().toString().endsWith(LogSegment.FILE_EXTENSION))
                    .sorted()
                    .reduce((first, second) -> second)
                    .orElseThrow();
        }
    }

    private static void appendRawBytes(Path path, byte[] bytes) throws IOException {
        try (FileChannel ch = FileChannel.open(path,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) {
                ch.write(buf);
            }
            ch.force(true);
        }
    }

    private static void flipBit(Path path, long offset) throws IOException {
        try (FileChannel ch = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            ByteBuffer one = ByteBuffer.allocate(1);
            ch.read(one, offset);
            one.flip();
            byte flipped = (byte) (one.get() ^ 0x01);
            one.clear();
            one.put(flipped);
            one.flip();
            ch.write(one, offset);
            ch.force(true);
        }
    }
}
