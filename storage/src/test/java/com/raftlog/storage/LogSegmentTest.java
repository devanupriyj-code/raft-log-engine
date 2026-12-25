package com.raftlog.storage;

import com.raftlog.storage.CorruptedRecordException.Reason;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LogSegmentTest {

    @TempDir
    Path tempDir;

    @Test
    void formatsAndParsesCanonicalSegmentFilenames() {
        assertThat(LogSegment.fileName(1L)).isEqualTo("00000000000000000001.wal");
        assertThat(LogSegment.fileName(4201L)).isEqualTo("00000000000000004201.wal");
        assertThat(LogSegment.parseBaseIndex(Path.of("00000000000000004201.wal"))).isEqualTo(4201L);

        assertThatThrownBy(() -> LogSegment.fileName(0L)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LogSegment.parseBaseIndex(Path.of("00000000000000000000.wal")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LogSegment.parseBaseIndex(Path.of("123.wal")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LogSegment.parseBaseIndex(Path.of("00000000000000000001.log")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void appendsReadsAndPersistsAcrossReopen() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        LogEntry e1 = entry(1L, 1L, "put a=1");
        LogEntry e2 = entry(1L, 2L, ""); // empty no-op payload
        LogEntry e3 = entry(2L, 3L, "put b=2");

        try (LogSegment segment = LogSegment.open(segPath, 1L, true)) {
            assertThat(segment.isEmpty()).isTrue();
            assertThat(segment.lastIndex()).isEqualTo(0L);
            assertThat(segment.nextIndex()).isEqualTo(1L);
            assertThat(segment.lastTerm()).isEqualTo(0L);

            assertThat(segment.append(e1, true)).isEqualTo(1L);
            assertThat(segment.append(e2, true)).isEqualTo(2L);
            assertThat(segment.append(e3, true)).isEqualTo(3L);

            assertThat(segment.entryCount()).isEqualTo(3);
            assertThat(segment.lastIndex()).isEqualTo(3L);
            assertThat(segment.lastTerm()).isEqualTo(2L);
            assertThat(segment.read(0L)).isEmpty();
            assertThat(segment.read(1L)).contains(e1);
            assertThat(segment.read(2L)).contains(e2);
            assertThat(segment.read(3L)).contains(e3);
            assertThat(segment.read(4L)).isEmpty();
            assertThat(segment.readRange(1L, 3L)).containsExactly(e1, e2, e3);
            assertThat(segment.readRange(2L, 10L)).containsExactly(e2, e3);
        }

        // Reopen and verify all state & entries survive restart
        try (LogSegment reopened = LogSegment.open(segPath, 1L, true)) {
            assertThat(reopened.entryCount()).isEqualTo(3);
            assertThat(reopened.lastIndex()).isEqualTo(3L);
            assertThat(reopened.lastTerm()).isEqualTo(2L);
            assertThat(reopened.recoveredTruncatedBytes()).isZero();
            assertThat(reopened.readRange(1L, 3L)).containsExactly(e1, e2, e3);

            LogEntry e4 = entry(2L, 4L, "put c=3");
            reopened.append(e4, true);
            assertThat(reopened.read(4L)).contains(e4);
        }
    }

    @Test
    void enforcesContiguousIndexingAndAtomicBatchValidation() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(10L));
        try (LogSegment segment = LogSegment.open(segPath, 10L, true)) {
            assertThatThrownBy(() -> segment.append(entry(1L, 11L, "gap"), true))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Non-contiguous");

            // Batch with gap at second entry must fail without writing any bytes
            List<LogEntry> badBatch = List.of(
                    entry(1L, 10L, "ok"),
                    entry(1L, 12L, "gap")
            );
            assertThatThrownBy(() -> segment.appendBatch(badBatch, true))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(segment.isEmpty()).isTrue();
            assertThat(Files.size(segPath)).isZero();

            // Valid batch writes all entries in one shot
            List<LogEntry> goodBatch = List.of(
                    entry(1L, 10L, "ten"),
                    entry(1L, 11L, "eleven"),
                    entry(2L, 12L, "twelve")
            );
            segment.appendBatch(goodBatch, true);
            assertThat(segment.entryCount()).isEqualTo(3);
            assertThat(segment.lastIndex()).isEqualTo(12L);
            assertThat(segment.lastTerm()).isEqualTo(2L);
            assertThat(segment.readRange(10L, 12L)).containsExactlyElementsOf(goodBatch);
        }
    }

    @Test
    void growsOffsetIndexBeyondInitialCapacity() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        int totalEntries = 1500;
        List<LogEntry> batch = new ArrayList<>(totalEntries);
        for (int i = 1; i <= totalEntries; i++) {
            batch.add(entry(1L, i, "v-" + i));
        }

        try (LogSegment segment = LogSegment.open(segPath, 1L, true)) {
            segment.appendBatch(batch, true);
            assertThat(segment.entryCount()).isEqualTo(totalEntries);
            assertThat(segment.read(1L)).contains(batch.getFirst());
            assertThat(segment.read(1025L)).contains(batch.get(1024));
            assertThat(segment.read(totalEntries)).contains(batch.getLast());
        }
    }

    @Test
    void truncatesSuffixForRaftConflictResolutionAndPersists() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        LogEntry e1 = entry(1L, 1L, "a");
        LogEntry e2 = entry(1L, 2L, "b");
        LogEntry e3 = entry(2L, 3L, "old-leader-1");
        LogEntry e4 = entry(2L, 4L, "old-leader-2");

        try (LogSegment segment = LogSegment.open(segPath, 1L, true)) {
            segment.appendBatch(List.of(e1, e2, e3, e4), true);

            // No-op when truncating past lastIndex
            segment.truncateFrom(5L);
            assertThat(segment.entryCount()).isEqualTo(4);

            // Truncate conflicting entries >= 3
            segment.truncateFrom(3L);
            assertThat(segment.entryCount()).isEqualTo(2);
            assertThat(segment.lastIndex()).isEqualTo(2L);
            assertThat(segment.lastTerm()).isEqualTo(1L);
            assertThat(segment.read(3L)).isEmpty();
            assertThat(Files.size(segPath)).isEqualTo(segment.sizeBytes());

            // Append diverged entries from new leader in term 3
            LogEntry newE3 = entry(3L, 3L, "new-leader-1");
            segment.append(newE3, true);
            assertThat(segment.lastTerm()).isEqualTo(3L);
            assertThat(segment.readRange(1L, 3L)).containsExactly(e1, e2, newE3);
        }

        try (LogSegment reopened = LogSegment.open(segPath, 1L, true)) {
            assertThat(reopened.entryCount()).isEqualTo(3);
            assertThat(reopened.lastTerm()).isEqualTo(3L);
            assertThat(reopened.read(3L)).contains(entry(3L, 3L, "new-leader-1"));

            // Truncate entire segment back to baseIndex
            reopened.truncateFrom(1L);
            assertThat(reopened.isEmpty()).isTrue();
            assertThat(reopened.lastIndex()).isZero();
            assertThat(reopened.lastTerm()).isZero();
            assertThat(Files.size(segPath)).isZero();
        }
    }

    @Test
    void recoversFromTornHeaderAtTailOfActiveSegment() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        LogEntry e1 = entry(1L, 1L, "committed-1");
        LogEntry e2 = entry(1L, 2L, "committed-2");
        long validSize;

        try (LogSegment segment = LogSegment.open(segPath, 1L, true)) {
            segment.appendBatch(List.of(e1, e2), true);
            validSize = segment.sizeBytes();
        }

        // Simulate crash after writing only 5 bytes of next frame's header
        appendRawBytes(segPath, new byte[]{0, 0, 0, 30, 0x12});
        assertThat(Files.size(segPath)).isEqualTo(validSize + 5);

        try (LogSegment recovered = LogSegment.open(segPath, 1L, true)) {
            assertThat(recovered.recoveredTruncatedBytes()).isEqualTo(5L);
            assertThat(recovered.entryCount()).isEqualTo(2);
            assertThat(recovered.sizeBytes()).isEqualTo(validSize);
            assertThat(Files.size(segPath)).isEqualTo(validSize);
            assertThat(recovered.readRange(1L, 2L)).containsExactly(e1, e2);

            // Appending after recovery must succeed cleanly
            LogEntry e3 = entry(2L, 3L, "after-recovery");
            recovered.append(e3, true);
            assertThat(recovered.read(3L)).contains(e3);
        }
    }

    @Test
    void recoversFromTornBodyAtTailOfActiveSegment() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        LogEntry e1 = entry(1L, 1L, "safe-1");
        LogEntry e2 = entry(1L, 2L, "safe-2");
        long validSize;

        try (LogSegment segment = LogSegment.open(segPath, 1L, true)) {
            segment.appendBatch(List.of(e1, e2), true);
            validSize = segment.sizeBytes();
        }

        // Write a partial 3rd frame (missing last 4 bytes of payload)
        ByteBuffer third = RecordCodec.encode(entry(1L, 3L, "incomplete-payload-bytes"));
        byte[] partial = new byte[third.remaining() - 4];
        third.get(partial);
        appendRawBytes(segPath, partial);

        try (LogSegment recovered = LogSegment.open(segPath, 1L, true)) {
            assertThat(recovered.recoveredTruncatedBytes()).isEqualTo(partial.length);
            assertThat(recovered.entryCount()).isEqualTo(2);
            assertThat(Files.size(segPath)).isEqualTo(validSize);
            assertThat(recovered.readRange(1L, 2L)).containsExactly(e1, e2);
        }
    }

    @Test
    void recoversFromCorruptedFinalFrameCrcInActiveSegment() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        LogEntry e1 = entry(1L, 1L, "first");
        LogEntry e2 = entry(1L, 2L, "torn-last-record");
        long sizeAfterFirst;
        long totalSize;

        try (LogSegment segment = LogSegment.open(segPath, 1L, true)) {
            segment.append(e1, true);
            sizeAfterFirst = segment.sizeBytes();
            segment.append(e2, true);
            totalSize = segment.sizeBytes();
        }

        // Corrupt the final byte of the last record
        flipByte(segPath, totalSize - 1);

        try (LogSegment recovered = LogSegment.open(segPath, 1L, true)) {
            assertThat(recovered.recoveredTruncatedBytes()).isEqualTo(totalSize - sizeAfterFirst);
            assertThat(recovered.entryCount()).isEqualTo(1);
            assertThat(recovered.read(1L)).contains(e1);
            assertThat(recovered.read(2L)).isEmpty();
        }
    }

    @Test
    void failsFastOnMidSegmentCorruptionEvenInActiveSegment() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        LogEntry e1 = entry(1L, 1L, "one");
        LogEntry e2 = entry(1L, 2L, "two-corrupted");
        LogEntry e3 = entry(1L, 3L, "three");
        long e2EndOffset;

        try (LogSegment segment = LogSegment.open(segPath, 1L, true)) {
            segment.append(e1, true);
            segment.append(e2, true);
            e2EndOffset = segment.sizeBytes();
            segment.append(e3, true);
        }

        // Flip a bit in the payload of record #2 (NOT the final record)
        flipByte(segPath, e2EndOffset - 1);

        assertThatThrownBy(() -> LogSegment.open(segPath, 1L, true))
                .isInstanceOf(CorruptedRecordException.class)
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.CRC_MISMATCH);
    }

    @Test
    void failsFastOnAnyCorruptionInSealedSegment() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        try (LogSegment segment = LogSegment.open(segPath, 1L, true)) {
            segment.append(entry(1L, 1L, "sealed-data"), true);
            segment.seal();
            assertThat(segment.isSealed()).isTrue();
            assertThatThrownBy(() -> segment.append(entry(1L, 2L, "rejected"), true))
                    .isInstanceOf(IllegalStateException.class);
        }

        // Trailing bytes on a sealed segment must fail fast, NOT truncate
        appendRawBytes(segPath, new byte[]{1, 2, 3});

        assertThatThrownBy(() -> LogSegment.open(segPath, 1L, false))
                .isInstanceOf(CorruptedRecordException.class)
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.TRUNCATED_HEADER);
    }

    @Test
    void failsFastOnNonContiguousIndicesOnDisk() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        ByteBuffer e1 = RecordCodec.encode(entry(1L, 1L, "one"));
        ByteBuffer e3 = RecordCodec.encode(entry(1L, 3L, "skipped-two")); // valid CRC, wrong index

        try (FileChannel ch = FileChannel.open(segPath,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            while (e1.hasRemaining()) {
                ch.write(e1);
            }
            while (e3.hasRemaining()) {
                ch.write(e3);
            }
        }

        assertThatThrownBy(() -> LogSegment.open(segPath, 1L, true))
                .isInstanceOf(CorruptedRecordException.class)
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.INVALID_METADATA);
    }

    @Test
    void detectsSilentBitRotDuringReadAfterOpen() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        try (LogSegment segment = LogSegment.open(segPath, 1L, true)) {
            segment.append(entry(1L, 1L, "important-payload"), true);

            // Simulate silent disk corruption after open
            flipByte(segPath, segment.sizeBytes() - 1);

            assertThatThrownBy(() -> segment.read(1L))
                    .isInstanceOf(CorruptedRecordException.class)
                    .extracting(e -> ((CorruptedRecordException) e).reason())
                    .isEqualTo(Reason.CRC_MISMATCH);
        }
    }

    @Test
    void rejectsOperationsAfterClose() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        LogSegment segment = LogSegment.open(segPath, 1L, true);
        segment.close();
        segment.close(); // idempotent

        assertThatThrownBy(() -> segment.append(entry(1L, 1L, "x"), true))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> segment.read(1L))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void truncatesPartialBytesOnAppendWriteFailureAndRemainsWritable() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        FileChannel raw = FileChannel.open(segPath,
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        FaultInjectingFileChannel faulty = new FaultInjectingFileChannel(raw);

        LogEntry e1 = entry(1L, 1L, "committed-entry");
        long validSizeAfterE1;

        try (LogSegment segment = LogSegment.openWithChannel(segPath, 1L, faulty, true)) {
            segment.append(e1, true);
            validSizeAfterE1 = segment.sizeBytes();

            // Write 12 partial bytes of a much larger entry, then simulate ENOSPC
            faulty.failNextWriteAfterBytes = 12;
            LogEntry bigFailed = entry(2L, 2L, "very-long-payload-that-fails-mid-write-with-enospc");
            assertThatThrownBy(() -> segment.append(bigFailed, true))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Simulated write failure");

            // File must be truncated back to validSizeAfterE1 with no leftover partial bytes
            assertThat(Files.size(segPath)).isEqualTo(validSizeAfterE1);
            assertThat(segment.entryCount()).isEqualTo(1);
            assertThat(segment.lastIndex()).isEqualTo(1L);
            assertThat(segment.lastTerm()).isEqualTo(1L);

            // Subsequent shorter entry must write cleanly with no trailing garbage
            LogEntry e2 = entry(2L, 2L, "ok");
            segment.append(e2, true);
            assertThat(segment.read(2L)).contains(e2);
        }

        // Strict sealed reopen proves zero trailing partial bytes remain on disk
        try (LogSegment reopened = LogSegment.open(segPath, 1L, false)) {
            assertThat(reopened.entryCount()).isEqualTo(2);
            assertThat(reopened.recoveredTruncatedBytes()).isZero();
            assertThat(reopened.read(1L)).contains(e1);
            assertThat(reopened.read(2L)).contains(entry(2L, 2L, "ok"));
        }
    }

    @Test
    void truncatesWrittenBytesOnAppendBatchSyncFailureAndAttachesSuppressedErrors() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        FileChannel raw = FileChannel.open(segPath,
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        FaultInjectingFileChannel faulty = new FaultInjectingFileChannel(raw);

        LogEntry e1 = entry(1L, 1L, "initial");
        long validSizeAfterE1;

        try (LogSegment segment = LogSegment.openWithChannel(segPath, 1L, faulty, true)) {
            segment.append(e1, true);
            validSizeAfterE1 = segment.sizeBytes();

            // Let batch write complete, then fail fsync
            faulty.failNextForce = true;
            List<LogEntry> failedBatch = List.of(
                    entry(1L, 2L, "batch-two"),
                    entry(1L, 3L, "batch-three"));
            assertThatThrownBy(() -> segment.appendBatch(failedBatch, true))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Simulated force failure");

            assertThat(Files.size(segPath)).isEqualTo(validSizeAfterE1);
            assertThat(segment.entryCount()).isEqualTo(1);
            assertThat(segment.lastIndex()).isEqualTo(1L);

            // If rollback truncate also fails, secondary IOException is attached as suppressed
            faulty.failNextForce = true;
            faulty.failNextTruncate = true;
            assertThatThrownBy(() -> segment.append(entry(1L, 2L, "double-fault"), true))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Simulated force failure")
                    .satisfies(ex -> {
                        assertThat(ex.getSuppressed()).hasSize(1);
                        assertThat(ex.getSuppressed()[0])
                                .isInstanceOf(IOException.class)
                                .hasMessageContaining("Simulated truncate failure");
                    });
        }
    }

    @Test
    void readRangeUsesSingleContiguousChannelReadAndDetectsBitRot() throws IOException {
        Path segPath = tempDir.resolve(LogSegment.fileName(1L));
        FileChannel raw = FileChannel.open(segPath,
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        FaultInjectingFileChannel faulty = new FaultInjectingFileChannel(raw);

        List<LogEntry> all = new java.util.ArrayList<>();
        for (int i = 1; i <= 20; i++) {
            all.add(entry(1L, i, "range-entry-" + i));
        }

        long offsetInsideEntry10;
        try (LogSegment segment = LogSegment.openWithChannel(segPath, 1L, faulty, true)) {
            segment.appendBatch(all.subList(0, 10), true);
            offsetInsideEntry10 = segment.sizeBytes() - 1;
            segment.appendBatch(all.subList(10, 20), true);

            faulty.positionalReadCalls = 0;
            List<LogEntry> slice = segment.readRange(3L, 18L);
            assertThat(slice).containsExactlyElementsOf(all.subList(2, 18));
            assertThat(faulty.positionalReadCalls).isEqualTo(1);

            // Corrupt a byte inside entry #10 and verify contiguous readRange still catches bit-rot
            flipByte(segPath, offsetInsideEntry10);
            assertThatThrownBy(() -> segment.readRange(3L, 18L))
                    .isInstanceOf(CorruptedRecordException.class)
                    .extracting(e -> ((CorruptedRecordException) e).reason())
                    .isEqualTo(Reason.CRC_MISMATCH);
        }
    }

    private static final class FaultInjectingFileChannel extends FileChannel {
        private final FileChannel delegate;
        int failNextWriteAfterBytes = -1;
        boolean failNextForce;
        boolean failNextTruncate;
        int positionalReadCalls;

        private FaultInjectingFileChannel(FileChannel delegate) {
            this.delegate = delegate;
        }

        @Override
        public int write(ByteBuffer src, long position) throws IOException {
            if (failNextWriteAfterBytes >= 0) {
                int toWrite = Math.min(failNextWriteAfterBytes, src.remaining());
                failNextWriteAfterBytes = -1;
                if (toWrite > 0) {
                    ByteBuffer partial = src.slice(src.position(), toWrite);
                    delegate.write(partial, position);
                    src.position(src.position() + toWrite);
                }
                throw new IOException("Simulated write failure (ENOSPC)");
            }
            return delegate.write(src, position);
        }

        @Override
        public void force(boolean metaData) throws IOException {
            if (failNextForce) {
                failNextForce = false;
                throw new IOException("Simulated force failure");
            }
            delegate.force(metaData);
        }

        @Override
        public FileChannel truncate(long size) throws IOException {
            if (failNextTruncate) {
                failNextTruncate = false;
                throw new IOException("Simulated truncate failure");
            }
            delegate.truncate(size);
            return this;
        }

        @Override
        public int read(ByteBuffer dst) throws IOException {
            return delegate.read(dst);
        }

        @Override
        public long read(ByteBuffer[] dsts, int offset, int length) throws IOException {
            return delegate.read(dsts, offset, length);
        }

        @Override
        public int write(ByteBuffer src) throws IOException {
            return delegate.write(src);
        }

        @Override
        public long write(ByteBuffer[] srcs, int offset, int length) throws IOException {
            return delegate.write(srcs, offset, length);
        }

        @Override
        public long position() throws IOException {
            return delegate.position();
        }

        @Override
        public FileChannel position(long newPosition) throws IOException {
            delegate.position(newPosition);
            return this;
        }

        @Override
        public long size() throws IOException {
            return delegate.size();
        }

        @Override
        public long transferTo(long position, long count, WritableByteChannel target) throws IOException {
            return delegate.transferTo(position, count, target);
        }

        @Override
        public long transferFrom(ReadableByteChannel src, long position, long count) throws IOException {
            return delegate.transferFrom(src, position, count);
        }

        @Override
        public int read(ByteBuffer dst, long position) throws IOException {
            positionalReadCalls++;
            return delegate.read(dst, position);
        }

        @Override
        public MappedByteBuffer map(MapMode mode, long position, long size) throws IOException {
            return delegate.map(mode, position, size);
        }

        @Override
        public FileLock lock(long position, long size, boolean shared) throws IOException {
            return delegate.lock(position, size, shared);
        }

        @Override
        public FileLock tryLock(long position, long size, boolean shared) throws IOException {
            return delegate.tryLock(position, size, shared);
        }

        @Override
        protected void implCloseChannel() throws IOException {
            delegate.close();
        }
    }

    private static LogEntry entry(long term, long index, String payload) {
        return new LogEntry(term, index, payload.getBytes(StandardCharsets.UTF_8));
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
