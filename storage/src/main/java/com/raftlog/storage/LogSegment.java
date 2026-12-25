package com.raftlog.storage;

import com.raftlog.storage.CorruptedRecordException.Reason;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * A single append-only Write-Ahead Log segment file backed by Java NIO {@link FileChannel}.
 *
 * <p>Each segment stores a contiguous range of 1-based Raft log entries starting at
 * {@link #baseIndex()}. On open, the segment scans existing records to validate CRC32 checksums
 * and build a dense primitive {@code long[]} byte-offset index for single-syscall {@code O(1)}
 * random reads.
 *
 * <p><b>Crash recovery policy:</b>
 * <ul>
 *   <li>When opened with {@code allowTailTruncation = true} (the active tail segment), incomplete
 *       trailing frames or a CRC mismatch on the final frame are truncated back to the last valid
 *       record boundary and synced.</li>
 *   <li>Corruption in a sealed segment ({@code allowTailTruncation = false}), mid-segment CRC
 *       mismatch, or non-contiguous indices always fail fast with
 *       {@link CorruptedRecordException}.</li>
 * </ul>
 *
 * <p><b>Thread safety:</b> Not thread-safe on its own; callers (such as {@code SegmentedWal})
 * must synchronize concurrent access externally.
 */
public final class LogSegment implements AutoCloseable {

    public static final String FILE_EXTENSION = ".wal";
    private static final int INITIAL_OFFSET_CAPACITY = 1024;
    private static final int MAX_RANGE_READ_CHUNK_BYTES = 16 * 1024 * 1024;

    private final Path path;
    private final long baseIndex;
    private final FileChannel channel;

    private long[] offsets;
    private int entryCount;
    private long writePosition;
    private long lastTerm;
    private long recoveredTruncatedBytes;
    private boolean sealed;
    private boolean closed;

    private LogSegment(Path path, long baseIndex, FileChannel channel) {
        this.path = path;
        this.baseIndex = baseIndex;
        this.channel = channel;
        this.offsets = new long[INITIAL_OFFSET_CAPACITY];
    }

    /**
     * Formats the canonical 20-digit zero-padded segment filename for {@code baseIndex}.
     * Lexicographical sorting of these filenames matches chronological index order.
     */
    public static String fileName(long baseIndex) {
        if (baseIndex < 1) {
            throw new IllegalArgumentException("baseIndex must be >= 1, got: " + baseIndex);
        }
        return String.format("%020d%s", baseIndex, FILE_EXTENSION);
    }

    /**
     * Parses the {@code baseIndex} from a canonical segment filename such as
     * {@code 00000000000000000001.wal}.
     */
    public static long parseBaseIndex(Path path) {
        Objects.requireNonNull(path, "path must not be null");
        String name = path.getFileName().toString();
        if (!name.endsWith(FILE_EXTENSION)) {
            throw new IllegalArgumentException("Invalid segment filename (missing .wal): " + name);
        }
        String prefix = name.substring(0, name.length() - FILE_EXTENSION.length());
        if (prefix.length() != 20) {
            throw new IllegalArgumentException("Invalid segment filename (expected 20 digits): " + name);
        }
        for (int i = 0; i < prefix.length(); i++) {
            if (!Character.isDigit(prefix.charAt(i))) {
                throw new IllegalArgumentException("Invalid segment filename (non-digit prefix): " + name);
            }
        }
        long baseIndex = Long.parseLong(prefix);
        if (baseIndex < 1) {
            throw new IllegalArgumentException("Segment baseIndex must be >= 1, got: " + baseIndex);
        }
        return baseIndex;
    }

    /**
     * Opens an existing segment file or creates a new one, scanning and validating all records.
     *
     * @param path                segment file path
     * @param baseIndex           1-based index of the first entry stored in this segment
     * @param allowTailTruncation {@code true} for the active (last) segment so torn tail writes
     *                            are safely truncated; {@code false} for sealed segments
     */
    public static LogSegment open(Path path, long baseIndex, boolean allowTailTruncation)
            throws IOException {
        Objects.requireNonNull(path, "path must not be null");
        if (baseIndex < 1) {
            throw new IllegalArgumentException("baseIndex must be >= 1, got: " + baseIndex);
        }

        FileChannel channel = FileChannel.open(
                path,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );

        return openWithChannel(path, baseIndex, channel, allowTailTruncation);
    }

    /**
     * Package-private entry point allowing tests to inject a custom {@link FileChannel}
     * (e.g., to simulate partial writes or {@code fsync} failures).
     */
    static LogSegment openWithChannel(
            Path path, long baseIndex, FileChannel channel, boolean allowTailTruncation)
            throws IOException {
        Objects.requireNonNull(path, "path must not be null");
        Objects.requireNonNull(channel, "channel must not be null");
        if (baseIndex < 1) {
            throw new IllegalArgumentException("baseIndex must be >= 1, got: " + baseIndex);
        }

        LogSegment segment = new LogSegment(path, baseIndex, channel);
        try {
            segment.recover(allowTailTruncation);
            if (!allowTailTruncation) {
                segment.sealed = true;
            }
            return segment;
        } catch (IOException | RuntimeException e) {
            try {
                channel.close();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    /**
     * Appends a single entry to this segment.
     *
     * @param entry the entry whose {@code index} must equal {@link #nextIndex()}
     * @param sync  if {@code true}, calls {@code FileChannel.force(true)} before returning
     * @return the appended entry's index
     */
    public long append(LogEntry entry, boolean sync) throws IOException {
        ensureOpen();
        ensureWritable();
        Objects.requireNonNull(entry, "entry must not be null");

        long expectedIndex = nextIndex();
        if (entry.index() != expectedIndex) {
            throw new IllegalArgumentException(
                    "Non-contiguous append: expected index " + expectedIndex + ", got " + entry.index());
        }

        ByteBuffer encoded = RecordCodec.encode(entry);
        int frameSize = encoded.remaining();
        long entryOffset = writePosition;

        try {
            writeFully(channel, encoded, entryOffset);
            if (sync) {
                channel.force(true);
            }
        } catch (IOException e) {
            rollbackWrite(entryOffset, e);
            throw e;
        }

        recordOffset(entryOffset);
        writePosition = entryOffset + frameSize;
        lastTerm = entry.term();
        return entry.index();
    }

    /**
     * Atomically validates and appends a contiguous batch of entries using a single write buffer
     * and (when {@code sync == true}) a single {@code fsync}.
     */
    public void appendBatch(List<LogEntry> entries, boolean sync) throws IOException {
        ensureOpen();
        ensureWritable();
        Objects.requireNonNull(entries, "entries must not be null");
        if (entries.isEmpty()) {
            return;
        }

        long expectedIndex = nextIndex();
        long totalBytesLong = 0;
        for (int i = 0; i < entries.size(); i++) {
            LogEntry entry = Objects.requireNonNull(entries.get(i), "batch contains null entry at index " + i);
            if (entry.index() != expectedIndex + i) {
                throw new IllegalArgumentException(
                        "Non-contiguous batch entry at position " + i
                                + ": expected index " + (expectedIndex + i)
                                + ", got " + entry.index());
            }
            totalBytesLong += RecordCodec.encodedSize(entry);
            if (totalBytesLong > Integer.MAX_VALUE) {
                throw new IllegalArgumentException("Batch encoded size exceeds 2 GiB buffer limit");
            }
        }

        ByteBuffer batchBuffer = ByteBuffer.allocate((int) totalBytesLong).order(ByteOrder.BIG_ENDIAN);
        long[] newOffsets = new long[entries.size()];
        long cursor = writePosition;
        for (int i = 0; i < entries.size(); i++) {
            LogEntry entry = entries.get(i);
            newOffsets[i] = cursor;
            int size = RecordCodec.encodedSize(entry);
            RecordCodec.encodeInto(entry, batchBuffer);
            cursor += size;
        }
        batchBuffer.flip();

        long batchOffset = writePosition;
        try {
            writeFully(channel, batchBuffer, batchOffset);
            if (sync) {
                channel.force(true);
            }
        } catch (IOException e) {
            rollbackWrite(batchOffset, e);
            throw e;
        }

        for (long offset : newOffsets) {
            recordOffset(offset);
        }
        writePosition = cursor;
        lastTerm = entries.getLast().term();
    }

    /**
     * Reads the entry at {@code index} using a single positional {@link FileChannel} read and
     * verifies its CRC32 checksum.
     *
     * @return the entry, or {@link Optional#empty()} if {@code index} is outside this segment
     */
    public Optional<LogEntry> read(long index) throws IOException {
        ensureOpen();
        if (entryCount == 0 || index < baseIndex || index > lastIndex()) {
            return Optional.empty();
        }

        int slot = (int) (index - baseIndex);
        long offset = offsets[slot];
        long nextOffset = (slot + 1 < entryCount) ? offsets[slot + 1] : writePosition;
        int frameSize = Math.toIntExact(nextOffset - offset);

        ByteBuffer frameBuf = ByteBuffer.allocate(frameSize).order(ByteOrder.BIG_ENDIAN);
        int bytesRead = readFully(channel, frameBuf, offset);
        if (bytesRead < frameSize) {
            throw new CorruptedRecordException(
                    Reason.TRUNCATED_BODY,
                    "Unexpected EOF reading index " + index + " at offset " + offset
                            + ": expected " + frameSize + " bytes, read " + bytesRead);
        }
        frameBuf.flip();

        LogEntry entry = RecordCodec.decode(frameBuf);
        if (entry.index() != index) {
            throw new CorruptedRecordException(
                    Reason.INVALID_METADATA,
                    "Index mismatch at offset " + offset + ": expected " + index + ", got " + entry.index());
        }
        return Optional.of(entry);
    }

    /**
     * Reads all entries in {@code [fromIndex, toIndexInclusive]} that reside within this segment
     * using contiguous {@link FileChannel} reads (chunked at 16 MiB for very large ranges) and
     * verifies every entry's CRC32 checksum.
     */
    public List<LogEntry> readRange(long fromIndex, long toIndexInclusive) throws IOException {
        ensureOpen();
        if (fromIndex < 1) {
            throw new IllegalArgumentException("fromIndex must be >= 1, got: " + fromIndex);
        }
        if (toIndexInclusive < fromIndex) {
            return List.of();
        }
        if (entryCount == 0) {
            return List.of();
        }

        long start = Math.max(fromIndex, baseIndex);
        long end = Math.min(toIndexInclusive, lastIndex());
        if (start > end) {
            return List.of();
        }

        int startSlot = Math.toIntExact(start - baseIndex);
        int endSlot = Math.toIntExact(end - baseIndex);
        List<LogEntry> result = new ArrayList<>(endSlot - startSlot + 1);

        int slot = startSlot;
        while (slot <= endSlot) {
            int chunkStartSlot = slot;
            long chunkStartOffset = offsets[chunkStartSlot];
            long chunkEndOffset = nextOffsetForSlot(chunkStartSlot);
            slot++;

            while (slot <= endSlot) {
                long candidateEnd = nextOffsetForSlot(slot);
                if (candidateEnd - chunkStartOffset > MAX_RANGE_READ_CHUNK_BYTES) {
                    break;
                }
                chunkEndOffset = candidateEnd;
                slot++;
            }

            int chunkBytes = Math.toIntExact(chunkEndOffset - chunkStartOffset);
            ByteBuffer chunkBuf = ByteBuffer.allocate(chunkBytes).order(ByteOrder.BIG_ENDIAN);
            int bytesRead = readFully(channel, chunkBuf, chunkStartOffset);
            if (bytesRead < chunkBytes) {
                throw new CorruptedRecordException(
                        Reason.TRUNCATED_BODY,
                        "Unexpected EOF reading range starting at index " + (baseIndex + chunkStartSlot)
                                + " (offset " + chunkStartOffset + "): expected " + chunkBytes
                                + " bytes, read " + bytesRead);
            }
            chunkBuf.flip();

            for (int i = chunkStartSlot; i < slot; i++) {
                long expectedIndex = baseIndex + i;
                LogEntry entry = RecordCodec.decode(chunkBuf);
                if (entry.index() != expectedIndex) {
                    throw new CorruptedRecordException(
                            Reason.INVALID_METADATA,
                            "Index mismatch at offset " + offsets[i] + ": expected "
                                    + expectedIndex + ", got " + entry.index());
                }
                result.add(entry);
            }
        }
        return result;
    }

    private long nextOffsetForSlot(int slot) {
        return (slot + 1 < entryCount) ? offsets[slot + 1] : writePosition;
    }

    /**
     * Truncates all entries with index {@code >= fromIndex} from disk and syncs the file.
     * Used during Raft log conflict resolution when a follower reconciles with a new leader.
     *
     * <p>If {@code fromIndex > lastIndex()}, this method is a no-op. If this segment was sealed
     * and gets truncated, it becomes writable again so new entries can be appended.
     */
    public void truncateFrom(long fromIndex) throws IOException {
        ensureOpen();
        if (fromIndex < baseIndex) {
            throw new IllegalArgumentException(
                    "Cannot truncate before segment baseIndex " + baseIndex + ", got: " + fromIndex);
        }
        if (entryCount == 0 || fromIndex > lastIndex()) {
            return;
        }

        int keepCount = Math.toIntExact(fromIndex - baseIndex);
        long newSize = offsets[keepCount];

        channel.truncate(newSize);
        channel.force(true);

        entryCount = keepCount;
        writePosition = newSize;
        sealed = false;
        lastTerm = (entryCount == 0) ? 0L : read(lastIndex()).orElseThrow().term();
    }

    /**
     * Flushes any buffered OS writes and file metadata to durable storage.
     */
    public void sync() throws IOException {
        ensureOpen();
        channel.force(true);
    }

    /**
     * Syncs and marks this segment as sealed (read-only for appends).
     */
    public void seal() throws IOException {
        ensureOpen();
        if (!sealed) {
            channel.force(true);
            sealed = true;
        }
    }

    public Path path() {
        return path;
    }

    public long baseIndex() {
        return baseIndex;
    }

    /**
     * Returns the index of the last entry in this segment, or {@code baseIndex - 1} if empty.
     */
    public long lastIndex() {
        return baseIndex + entryCount - 1;
    }

    /**
     * Returns the next contiguous log index expected by {@link #append(LogEntry, boolean)}.
     */
    public long nextIndex() {
        return baseIndex + entryCount;
    }

    /**
     * Returns the term of the last entry in this segment, or {@code 0} if empty.
     */
    public long lastTerm() {
        return lastTerm;
    }

    public int entryCount() {
        return entryCount;
    }

    public boolean isEmpty() {
        return entryCount == 0;
    }

    public boolean isSealed() {
        return sealed;
    }

    public long sizeBytes() {
        return writePosition;
    }

    /**
     * Number of trailing torn/corrupted bytes truncated when this segment was opened.
     */
    public long recoveredTruncatedBytes() {
        return recoveredTruncatedBytes;
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            channel.close();
        }
    }

    private void recover(boolean allowTailTruncation) throws IOException {
        long fileSize = channel.size();
        long offset = 0;
        long expectedIndex = baseIndex;
        ByteBuffer prefixBuf = ByteBuffer.allocate(RecordCodec.PREFIX_SIZE).order(ByteOrder.BIG_ENDIAN);

        while (offset < fileSize) {
            long remaining = fileSize - offset;
            if (remaining < RecordCodec.PREFIX_SIZE) {
                truncateTailOrThrow(
                        allowTailTruncation,
                        offset,
                        fileSize,
                        new CorruptedRecordException(
                                Reason.TRUNCATED_HEADER,
                                "Incomplete frame header at offset " + offset + " in " + path.getFileName()
                                        + ": " + remaining + " trailing bytes"));
                break;
            }

            prefixBuf.clear();
            readFully(channel, prefixBuf, offset);
            prefixBuf.flip();

            int bodyLength;
            try {
                bodyLength = RecordCodec.validateBodyLength(prefixBuf.getInt());
            } catch (CorruptedRecordException e) {
                truncateTailOrThrow(allowTailTruncation, offset, fileSize, e);
                break;
            }

            long totalFrameSize = (long) RecordCodec.PREFIX_SIZE + bodyLength;
            if (remaining < totalFrameSize) {
                truncateTailOrThrow(
                        allowTailTruncation,
                        offset,
                        fileSize,
                        new CorruptedRecordException(
                                Reason.TRUNCATED_BODY,
                                "Incomplete frame body at offset " + offset + " in " + path.getFileName()
                                        + ": expected " + totalFrameSize + " bytes, remaining " + remaining));
                break;
            }

            ByteBuffer frameBuf = ByteBuffer.allocate((int) totalFrameSize).order(ByteOrder.BIG_ENDIAN);
            readFully(channel, frameBuf, offset);
            frameBuf.flip();

            LogEntry entry;
            try {
                entry = RecordCodec.decode(frameBuf);
            } catch (CorruptedRecordException e) {
                if (e.reason() == Reason.INVALID_METADATA) {
                    throw e;
                }
                // Only treat a CRC mismatch as a torn tail write if this frame reaches EOF.
                // A CRC mismatch with additional bytes following it indicates mid-log corruption.
                boolean isFinalFrame = (offset + totalFrameSize == fileSize);
                if (e.reason() == Reason.CRC_MISMATCH && !isFinalFrame) {
                    throw e;
                }
                truncateTailOrThrow(allowTailTruncation, offset, fileSize, e);
                break;
            }

            if (entry.index() != expectedIndex) {
                throw new CorruptedRecordException(
                        Reason.INVALID_METADATA,
                        "Non-contiguous index at offset " + offset + " in " + path.getFileName()
                                + ": expected " + expectedIndex + ", got " + entry.index());
            }

            recordOffset(offset);
            lastTerm = entry.term();
            expectedIndex++;
            offset += totalFrameSize;
        }

        writePosition = offset;
    }

    private void truncateTailOrThrow(
            boolean allowTailTruncation,
            long validOffset,
            long originalFileSize,
            CorruptedRecordException cause) throws IOException {
        if (!allowTailTruncation) {
            throw cause;
        }
        channel.truncate(validOffset);
        channel.force(true);
        recoveredTruncatedBytes = originalFileSize - validOffset;
    }

    private void rollbackWrite(long targetSize, IOException primary) {
        try {
            if (channel.size() > targetSize) {
                channel.truncate(targetSize);
            }
        } catch (IOException suppressed) {
            primary.addSuppressed(suppressed);
        }
    }

    private void recordOffset(long offset) {
        if (entryCount == offsets.length) {
            offsets = Arrays.copyOf(offsets, offsets.length * 2);
        }
        offsets[entryCount++] = offset;
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("LogSegment is closed: " + path);
        }
    }

    private void ensureWritable() {
        if (sealed) {
            throw new IllegalStateException("Cannot append to sealed LogSegment: " + path);
        }
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
        long currentPos = position;
        while (buffer.hasRemaining()) {
            int written = channel.write(buffer, currentPos);
            if (written <= 0) {
                throw new IOException("FileChannel.write made no progress at offset " + currentPos);
            }
            currentPos += written;
        }
    }

    private static int readFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
        long currentPos = position;
        int totalRead = 0;
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, currentPos);
            if (read == -1) {
                break;
            }
            totalRead += read;
            currentPos += read;
        }
        return totalRead;
    }
}
