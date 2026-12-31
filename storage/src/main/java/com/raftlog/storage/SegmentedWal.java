package com.raftlog.storage;

import com.raftlog.storage.CorruptedRecordException.Reason;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

/**
 * Multi-segment crash-safe {@link WriteAheadLog} backed by {@link LogSegment} files.
 *
 * <p>Segments are stored in a directory as {@code <20-digit baseIndex>.wal}. When appending a
 * record would exceed {@code maxSegmentSizeBytes}, the active segment is synced and sealed and
 * a new segment is created at {@code nextIndex}.
 *
 * <p><b>Thread safety:</b> Thread-safe via an internal {@link ReentrantReadWriteLock}; multiple
 * concurrent readers may read in parallel while writers and truncations hold exclusive access.
 */
public final class SegmentedWal implements WriteAheadLog {

    /** Default maximum segment size (64 MiB). */
    public static final long DEFAULT_MAX_SEGMENT_SIZE_BYTES = 64L * 1024 * 1024;

    /** Name of the exclusive lock file created inside the WAL directory. */
    public static final String LOCK_FILE_NAME = "LOCK";

    private final Path directory;
    private final long maxSegmentSizeBytes;
    private final boolean syncOnAppend;
    private final DirectoryLock directoryLock;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private final List<LogSegment> segments;
    private final long recoveredTruncatedBytes;
    private boolean closed;

    private SegmentedWal(
            Path directory,
            long maxSegmentSizeBytes,
            boolean syncOnAppend,
            DirectoryLock directoryLock,
            List<LogSegment> segments,
            long recoveredTruncatedBytes) {
        this.directory = directory;
        this.maxSegmentSizeBytes = maxSegmentSizeBytes;
        this.syncOnAppend = syncOnAppend;
        this.directoryLock = directoryLock;
        this.segments = segments;
        this.recoveredTruncatedBytes = recoveredTruncatedBytes;
    }

    /**
     * Opens or creates a {@code SegmentedWal} in {@code directory} with the default 64 MiB
     * segment size limit and {@code fsync} enabled on every append.
     */
    public static SegmentedWal open(Path directory) throws IOException {
        return open(directory, DEFAULT_MAX_SEGMENT_SIZE_BYTES, true);
    }

    /**
     * Opens or creates a {@code SegmentedWal} in {@code directory} with a custom segment size
     * limit and {@code fsync} enabled on every append.
     */
    public static SegmentedWal open(Path directory, long maxSegmentSizeBytes) throws IOException {
        return open(directory, maxSegmentSizeBytes, true);
    }

    /**
     * Opens or creates a {@code SegmentedWal} in {@code directory} expecting the log to start at
     * index {@code 1}.
     *
     * @param directory           WAL directory (created if it does not exist)
     * @param maxSegmentSizeBytes soft size cap in bytes before rolling over to a new segment
     * @param syncOnAppend        whether to call {@code fsync} on every {@code append} / {@code appendBatch}
     */
    public static SegmentedWal open(Path directory, long maxSegmentSizeBytes, boolean syncOnAppend)
            throws IOException {
        return open(directory, maxSegmentSizeBytes, syncOnAppend, 1L);
    }

    /**
     * Opens or creates a {@code SegmentedWal} in {@code directory}, verifying that the initial
     * segment starts at {@code expectedFirstIndex} (default {@code 1}, or a snapshot-compacted
     * boundary in Phase 3).
     *
     * @param directory           WAL directory (created if it does not exist)
     * @param maxSegmentSizeBytes soft size cap in bytes before rolling over to a new segment
     * @param syncOnAppend        whether to call {@code fsync} on every {@code append} / {@code appendBatch}
     * @param expectedFirstIndex  1-based base index expected for the first segment ({@code >= 1})
     */
    public static SegmentedWal open(
            Path directory,
            long maxSegmentSizeBytes,
            boolean syncOnAppend,
            long expectedFirstIndex) throws IOException {
        if (expectedFirstIndex < 1) {
            throw new IllegalArgumentException(
                    "expectedFirstIndex must be >= 1, got: " + expectedFirstIndex);
        }
        return openInternal(directory, maxSegmentSizeBytes, syncOnAppend, expectedFirstIndex, expectedFirstIndex);
    }

    /**
     * Opens or creates a {@code SegmentedWal} using the latest persisted Raft snapshot boundary.
     *
     * <p>When {@code snapshotLastIncludedIndex == 0}, the first segment must start at index {@code 1}.
     * When {@code snapshotLastIncludedIndex > 0}, any retained prefix segment with
     * {@code 1 <= baseIndex <= snapshotLastIncludedIndex + 1} is valid (supporting mid-segment
     * {@link #truncatePrefix(long)} retention), while a missing prefix segment starting past
     * {@code snapshotLastIncludedIndex + 1} fails fast.
     */
    public static SegmentedWal openWithSnapshotIndex(
            Path directory,
            long maxSegmentSizeBytes,
            boolean syncOnAppend,
            long snapshotLastIncludedIndex) throws IOException {
        if (snapshotLastIncludedIndex < 0) {
            throw new IllegalArgumentException(
                    "snapshotLastIncludedIndex must be >= 0, got: " + snapshotLastIncludedIndex);
        }
        if (snapshotLastIncludedIndex == 0L) {
            return openInternal(directory, maxSegmentSizeBytes, syncOnAppend, 1L, 1L);
        }
        long maxAllowedFirst = snapshotLastIncludedIndex + 1L;
        return openInternal(directory, maxSegmentSizeBytes, syncOnAppend, 1L, maxAllowedFirst);
    }

    private static SegmentedWal openInternal(
            Path directory,
            long maxSegmentSizeBytes,
            boolean syncOnAppend,
            long minAllowedFirstIndex,
            long maxAllowedFirstIndex) throws IOException {
        Objects.requireNonNull(directory, "directory must not be null");
        if (maxSegmentSizeBytes <= 0) {
            throw new IllegalArgumentException(
                    "maxSegmentSizeBytes must be > 0, got: " + maxSegmentSizeBytes);
        }

        Files.createDirectories(directory);

        DirectoryLock directoryLock = acquireDirectoryLock(directory);
        List<LogSegment> opened = new ArrayList<>();
        long truncatedBytes = 0L;

        try {
            List<SegmentFile> discovered = discoverSegmentFiles(directory);
            if (discovered.isEmpty()) {
                Path initialPath = directory.resolve(LogSegment.fileName(maxAllowedFirstIndex));
                opened.add(LogSegment.open(initialPath, maxAllowedFirstIndex, true));
                syncDirectory(directory);
            } else {
                SegmentFile first = discovered.getFirst();
                if (first.baseIndex() < minAllowedFirstIndex || first.baseIndex() > maxAllowedFirstIndex) {
                    throw new CorruptedRecordException(
                            Reason.INVALID_METADATA,
                            "Missing prefix segment: expected first segment baseIndex in ["
                                    + minAllowedFirstIndex + ", " + maxAllowedFirstIndex
                                    + "], but found " + first.path().getFileName()
                                    + " (baseIndex=" + first.baseIndex() + ")");
                }

                for (int i = 0; i < discovered.size(); i++) {
                    SegmentFile file = discovered.get(i);
                    boolean isLast = (i == discovered.size() - 1);
                    LogSegment segment = LogSegment.open(file.path(), file.baseIndex(), isLast);
                    opened.add(segment);

                    if (i > 0) {
                        LogSegment previous = opened.get(i - 1);
                        if (previous.isEmpty()) {
                            throw new CorruptedRecordException(
                                    Reason.INVALID_METADATA,
                                    "Empty sealed segment encountered before " + file.path().getFileName());
                        }
                        long expectedBaseIndex = previous.lastIndex() + 1;
                        if (segment.baseIndex() != expectedBaseIndex) {
                            throw new CorruptedRecordException(
                                    Reason.INVALID_METADATA,
                                    "Non-contiguous segment boundary: previous segment ended at "
                                            + previous.lastIndex()
                                            + ", but " + file.path().getFileName()
                                            + " starts at " + segment.baseIndex());
                        }
                    }

                    if (isLast) {
                        truncatedBytes = segment.recoveredTruncatedBytes();
                    }
                }
            }
        } catch (IOException | RuntimeException e) {
            closeAllSuppressing(opened, e);
            closeSuppressing(directoryLock, e);
            throw e;
        }

        return new SegmentedWal(
                directory, maxSegmentSizeBytes, syncOnAppend, directoryLock, opened, truncatedBytes);
    }

    @Override
    public long append(LogEntry entry) throws IOException {
        Objects.requireNonNull(entry, "entry must not be null");
        int frameSize = RecordCodec.encodedSize(entry);

        lock.writeLock().lock();
        try {
            ensureOpen();
            long expectedIndex = nextIndexLocked();
            if (entry.index() != expectedIndex) {
                throw new IllegalArgumentException(
                        "Non-contiguous append: expected index " + expectedIndex + ", got " + entry.index());
            }

            LogSegment target = maybeRollOverLocked(frameSize);
            return target.append(entry, syncOnAppend);
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public void appendBatch(List<LogEntry> entries) throws IOException {
        Objects.requireNonNull(entries, "entries must not be null");
        if (entries.isEmpty()) {
            return;
        }

        lock.writeLock().lock();
        try {
            ensureOpen();
            long expectedIndex = nextIndexLocked();
            int[] frameSizes = new int[entries.size()];
            for (int i = 0; i < entries.size(); i++) {
                LogEntry entry = Objects.requireNonNull(
                        entries.get(i), "batch contains null entry at index " + i);
                if (entry.index() != expectedIndex + i) {
                    throw new IllegalArgumentException(
                            "Non-contiguous batch entry at position " + i
                                    + ": expected index " + (expectedIndex + i)
                                    + ", got " + entry.index());
                }
                frameSizes[i] = RecordCodec.encodedSize(entry);
            }

            int originalSegmentCount = segments.size();
            long rollbackFromIndex = expectedIndex;
            try {
                int cursor = 0;
                while (cursor < entries.size()) {
                    LogSegment target = maybeRollOverLocked(frameSizes[cursor]);
                    long projectedSize = target.sizeBytes() + frameSizes[cursor];
                    int chunkEnd = cursor + 1;

                    while (chunkEnd < entries.size()
                            && projectedSize + frameSizes[chunkEnd] <= maxSegmentSizeBytes) {
                        projectedSize += frameSizes[chunkEnd];
                        chunkEnd++;
                    }

                    boolean isFinalChunk = (chunkEnd == entries.size());
                    // Non-final chunks will be synced by active.seal() on the immediate rollover.
                    target.appendBatch(entries.subList(cursor, chunkEnd), isFinalChunk && syncOnAppend);
                    cursor = chunkEnd;
                }
            } catch (IOException | RuntimeException e) {
                rollbackBatchLocked(originalSegmentCount, rollbackFromIndex, e);
                throw e;
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void rollbackBatchLocked(int originalSegmentCount, long rollbackFromIndex, Throwable primary) {
        boolean deletedAny = false;
        for (int i = segments.size() - 1; i >= originalSegmentCount; i--) {
            LogSegment added = segments.remove(i);
            try {
                added.close();
            } catch (IOException suppressed) {
                primary.addSuppressed(suppressed);
            }
            try {
                Files.deleteIfExists(added.path());
                deletedAny = true;
            } catch (IOException suppressed) {
                primary.addSuppressed(suppressed);
            }
        }

        if (!segments.isEmpty()) {
            LogSegment originalActive = segments.get(originalSegmentCount - 1);
            if (!originalActive.isEmpty() && rollbackFromIndex <= originalActive.lastIndex()) {
                try {
                    originalActive.truncateFrom(rollbackFromIndex);
                } catch (IOException suppressed) {
                    primary.addSuppressed(suppressed);
                }
            }
        }

        if (deletedAny) {
            try {
                syncDirectory(directory);
            } catch (IOException suppressed) {
                primary.addSuppressed(suppressed);
            }
        }
    }

    @Override
    public Optional<LogEntry> read(long index) throws IOException {
        lock.readLock().lock();
        try {
            ensureOpen();
            if (index < 1 || isEmptyLocked() || index > lastIndexLocked()) {
                return Optional.empty();
            }
            int segIdx = findSegmentIndexLocked(index);
            if (segIdx < 0) {
                return Optional.empty();
            }
            return segments.get(segIdx).read(index);
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public List<LogEntry> readRange(long fromIndex, long toIndexInclusive) throws IOException {
        if (fromIndex < 1) {
            throw new IllegalArgumentException("fromIndex must be >= 1, got: " + fromIndex);
        }

        lock.readLock().lock();
        try {
            ensureOpen();
            if (toIndexInclusive < fromIndex || isEmptyLocked()) {
                return List.of();
            }

            long start = Math.max(fromIndex, firstIndexLocked());
            long end = Math.min(toIndexInclusive, lastIndexLocked());
            if (start > end) {
                return List.of();
            }

            int startSeg = findSegmentIndexLocked(start);
            int endSeg = findSegmentIndexLocked(end);
            int capacity = Math.toIntExact(end - start + 1);
            List<LogEntry> result = new ArrayList<>(capacity);
            for (int i = startSeg; i <= endSeg; i++) {
                result.addAll(segments.get(i).readRange(start, end));
            }
            return result;
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public void truncateSuffix(long fromIndex) throws IOException {
        if (fromIndex < 1) {
            throw new IllegalArgumentException("fromIndex must be >= 1, got: " + fromIndex);
        }

        lock.writeLock().lock();
        try {
            ensureOpen();
            if (isEmptyLocked() || fromIndex > lastIndexLocked()) {
                return;
            }

            long firstIdx = firstIndexLocked();
            if (fromIndex < firstIdx) {
                throw new IllegalArgumentException(
                        "Cannot truncate before firstIndex " + firstIdx + ", got: " + fromIndex);
            }

            int targetIdx = findSegmentIndexLocked(fromIndex);
            LogSegment target = segments.get(targetIdx);

            // Delete tail segments in reverse order so a mid-truncation crash never leaves a gap.
            boolean deleteTarget = (fromIndex == target.baseIndex() && targetIdx > 0);
            int firstDeleteIdx = deleteTarget ? targetIdx : targetIdx + 1;
            boolean deletedAny = false;

            for (int i = segments.size() - 1; i >= firstDeleteIdx; i--) {
                LogSegment removed = segments.remove(i);
                removed.close();
                Files.deleteIfExists(removed.path());
                deletedAny = true;
            }

            if (!deleteTarget) {
                target.truncateFrom(fromIndex);
            }

            if (deletedAny) {
                syncDirectory(directory);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public void truncatePrefix(long upToIndexInclusive) throws IOException {
        if (upToIndexInclusive < 1) {
            throw new IllegalArgumentException(
                    "upToIndexInclusive must be >= 1, got: " + upToIndexInclusive);
        }

        lock.writeLock().lock();
        try {
            ensureOpen();
            if (isEmptyLocked() || upToIndexInclusive > lastIndexLocked()) {
                throw new IllegalArgumentException(
                        "Cannot compact beyond lastIndex " + lastIndexLocked()
                                + ", got: " + upToIndexInclusive);
            }
            if (upToIndexInclusive < firstIndexLocked()) {
                return;
            }

            if (upToIndexInclusive == lastIndexLocked()) {
                // Create the next empty segment first so a mid-delete crash never leaves zero segments.
                long nextBase = upToIndexInclusive + 1;
                Path nextPath = directory.resolve(LogSegment.fileName(nextBase));
                LogSegment fresh = LogSegment.open(nextPath, nextBase, true);
                syncDirectory(directory);

                List<LogSegment> toRemove = new ArrayList<>(segments);
                segments.clear();
                segments.add(fresh);
                for (LogSegment old : toRemove) {
                    old.close();
                    Files.deleteIfExists(old.path());
                }
                syncDirectory(directory);
                return;
            }

            boolean deletedAny = false;
            while (segments.size() > 1 && segments.getFirst().lastIndex() <= upToIndexInclusive) {
                LogSegment removed = segments.removeFirst();
                removed.close();
                Files.deleteIfExists(removed.path());
                deletedAny = true;
            }
            if (deletedAny) {
                syncDirectory(directory);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public void resetToIndex(long nextBaseIndex) throws IOException {
        if (nextBaseIndex < 1) {
            throw new IllegalArgumentException("nextBaseIndex must be >= 1, got: " + nextBaseIndex);
        }

        lock.writeLock().lock();
        try {
            ensureOpen();

            LogSegment matching = null;
            for (LogSegment seg : segments) {
                if (seg.baseIndex() == nextBaseIndex) {
                    matching = seg;
                    break;
                }
            }

            if (matching != null) {
                matching.truncateFrom(nextBaseIndex);
                List<LogSegment> toRemove = new ArrayList<>(segments.size() - 1);
                for (LogSegment seg : segments) {
                    if (seg != matching) {
                        toRemove.add(seg);
                    }
                }
                segments.clear();
                segments.add(matching);
                for (LogSegment old : toRemove) {
                    old.close();
                    Files.deleteIfExists(old.path());
                }
                if (!toRemove.isEmpty()) {
                    syncDirectory(directory);
                }
                return;
            }

            // Create and sync the replacement segment BEFORE removing old segments so a failure
            // or crash never leaves zero segments on disk or an empty in-memory segments list.
            Path freshPath = directory.resolve(LogSegment.fileName(nextBaseIndex));
            LogSegment fresh = LogSegment.open(freshPath, nextBaseIndex, true);
            try {
                syncDirectory(directory);
            } catch (IOException | RuntimeException e) {
                try {
                    fresh.close();
                } catch (IOException suppressed) {
                    e.addSuppressed(suppressed);
                }
                try {
                    Files.deleteIfExists(freshPath);
                } catch (IOException suppressed) {
                    e.addSuppressed(suppressed);
                }
                throw e;
            }

            List<LogSegment> toRemove = new ArrayList<>(segments);
            segments.clear();
            segments.add(fresh);
            for (LogSegment old : toRemove) {
                old.close();
                Files.deleteIfExists(old.path());
            }
            syncDirectory(directory);
        } finally {
            lock.writeLock().unlock();
        }
    }

    @Override
    public long firstIndex() {
        lock.readLock().lock();
        try {
            ensureOpen();
            return firstIndexLocked();
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public long lastIndex() {
        lock.readLock().lock();
        try {
            ensureOpen();
            return lastIndexLocked();
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public long lastTerm() {
        lock.readLock().lock();
        try {
            ensureOpen();
            LogSegment active = activeSegmentLocked();
            if (!active.isEmpty()) {
                return active.lastTerm();
            }
            if (segments.size() > 1) {
                return segments.get(segments.size() - 2).lastTerm();
            }
            return 0L;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Flushes any buffered OS writes in the active segment to durable storage.
     */
    public void sync() throws IOException {
        lock.writeLock().lock();
        try {
            ensureOpen();
            activeSegmentLocked().sync();
        } finally {
            lock.writeLock().unlock();
        }
    }

    public Path directory() {
        return directory;
    }

    public int segmentCount() {
        lock.readLock().lock();
        try {
            ensureOpen();
            return segments.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Number of trailing torn/corrupted bytes truncated from the final segment during recovery.
     */
    public long recoveredTruncatedBytes() {
        return recoveredTruncatedBytes;
    }

    @Override
    public void close() throws IOException {
        lock.writeLock().lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            IOException firstError = null;
            for (LogSegment segment : segments) {
                try {
                    segment.close();
                } catch (IOException e) {
                    if (firstError == null) {
                        firstError = e;
                    } else {
                        firstError.addSuppressed(e);
                    }
                }
            }
            try {
                directoryLock.close();
            } catch (IOException e) {
                if (firstError == null) {
                    firstError = e;
                } else {
                    firstError.addSuppressed(e);
                }
            }
            if (firstError != null) {
                throw firstError;
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    private LogSegment maybeRollOverLocked(int nextFrameSize) throws IOException {
        LogSegment active = activeSegmentLocked();
        boolean needsRollover = active.isSealed()
                || (!active.isEmpty() && active.sizeBytes() + nextFrameSize > maxSegmentSizeBytes);
        if (!needsRollover) {
            return active;
        }

        active.seal();
        long nextBaseIndex = active.nextIndex();
        Path nextPath = directory.resolve(LogSegment.fileName(nextBaseIndex));
        LogSegment nextSegment = LogSegment.open(nextPath, nextBaseIndex, true);
        syncDirectory(directory);
        segments.add(nextSegment);
        return nextSegment;
    }

    private LogSegment activeSegmentLocked() {
        return segments.getLast();
    }

    private boolean isEmptyLocked() {
        return segments.size() == 1 && segments.getFirst().isEmpty();
    }

    private long firstIndexLocked() {
        return isEmptyLocked() ? 0L : segments.getFirst().baseIndex();
    }

    private long lastIndexLocked() {
        return isEmptyLocked() ? 0L : activeSegmentLocked().lastIndex();
    }

    private long nextIndexLocked() {
        return activeSegmentLocked().nextIndex();
    }

    /**
     * Binary searches {@link #segments} for the largest {@code baseIndex <= index}.
     *
     * @return segment list index, or {@code -1} if {@code index} precedes the first segment
     */
    private int findSegmentIndexLocked(long index) {
        int low = 0;
        int high = segments.size() - 1;
        int result = -1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            long base = segments.get(mid).baseIndex();
            if (base <= index) {
                result = mid;
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        return result;
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("SegmentedWal is closed: " + directory);
        }
    }

    private static List<SegmentFile> discoverSegmentFiles(Path directory) throws IOException {
        List<SegmentFile> files = new ArrayList<>();
        try (Stream<Path> entries = Files.list(directory)) {
            for (Path path : entries.toList()) {
                if (!Files.isRegularFile(path)) {
                    continue;
                }
                String name = path.getFileName().toString();
                if (!name.endsWith(LogSegment.FILE_EXTENSION)) {
                    continue;
                }
                long baseIndex = LogSegment.parseBaseIndex(path);
                files.add(new SegmentFile(path, baseIndex));
            }
        }
        files.sort(Comparator.comparingLong(SegmentFile::baseIndex));
        return files;
    }

    private static void syncDirectory(Path directory) throws IOException {
        try (FileChannel dirChannel = FileChannel.open(directory, StandardOpenOption.READ)) {
            dirChannel.force(true);
        } catch (AccessDeniedException | UnsupportedOperationException ignored) {
            // Some platforms (e.g., Windows) do not allow opening a directory with FileChannel.
        }
    }

    private static DirectoryLock acquireDirectoryLock(Path directory) throws IOException {
        Path lockPath = directory.resolve(LOCK_FILE_NAME);
        FileChannel lockChannel = FileChannel.open(
                lockPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE);
        try {
            FileLock fileLock = lockChannel.tryLock();
            if (fileLock == null) {
                closeChannelQuietly(lockChannel, null);
                throw new IOException("WAL directory is already locked by another process: " + directory);
            }
            return new DirectoryLock(lockChannel, fileLock);
        } catch (OverlappingFileLockException e) {
            closeChannelQuietly(lockChannel, e);
            throw new IOException("WAL directory is already locked: " + directory, e);
        } catch (IOException | RuntimeException e) {
            closeChannelQuietly(lockChannel, e);
            throw e;
        }
    }

    private static void closeChannelQuietly(FileChannel channel, Throwable primary) {
        try {
            channel.close();
        } catch (IOException suppressed) {
            if (primary != null) {
                primary.addSuppressed(suppressed);
            }
        }
    }

    private static void closeSuppressing(DirectoryLock directoryLock, Throwable primary) {
        try {
            directoryLock.close();
        } catch (IOException suppressed) {
            primary.addSuppressed(suppressed);
        }
    }

    private static void closeAllSuppressing(List<LogSegment> segments, Throwable primary) {
        for (LogSegment segment : segments) {
            try {
                segment.close();
            } catch (IOException suppressed) {
                primary.addSuppressed(suppressed);
            }
        }
    }

    private record DirectoryLock(FileChannel channel, FileLock fileLock) implements AutoCloseable {
        @Override
        public void close() throws IOException {
            IOException firstError = null;
            try {
                if (fileLock.isValid()) {
                    fileLock.release();
                }
            } catch (IOException e) {
                firstError = e;
            }
            try {
                channel.close();
            } catch (IOException e) {
                if (firstError == null) {
                    firstError = e;
                } else {
                    firstError.addSuppressed(e);
                }
            }
            if (firstError != null) {
                throw firstError;
            }
        }
    }

    private record SegmentFile(Path path, long baseIndex) {
    }
}
