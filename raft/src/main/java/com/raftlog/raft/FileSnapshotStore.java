package com.raftlog.raft;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.Optional;
import java.util.zip.CRC32;

/**
 * Crash-safe file-backed {@link SnapshotStore}.
 *
 * <p>Persists a CRC32-protected Big-Endian binary file via temp-file write, {@code fsync},
 * atomic rename, and parent-directory {@code fsync}:
 *
 * <pre>
 * +---------------+---------------+-----------------------+----------------------+--------------+---------------+
 * |  magic (4 B)  |  crc32 (4 B)  | lastIncludedIdx (8 B) | lastIncludedTerm(8B) | dataLen (4B) | data (N B)    |
 * +---------------+---------------+-----------------------+----------------------+--------------+---------------+
 *                                  |<--------------------------- covered by CRC32 ------------------------------>|
 * </pre>
 */
public final class FileSnapshotStore implements SnapshotStore {

    private static final int MAGIC = 0x5246534E; // "RFSN"
    private static final int HEADER_SIZE = Integer.BYTES + Integer.BYTES;
    private static final int MIN_BODY_SIZE = Long.BYTES + Long.BYTES + Integer.BYTES;
    private static final int MIN_FILE_SIZE = HEADER_SIZE + MIN_BODY_SIZE;

    @FunctionalInterface
    interface TempFileWriter {
        void writeAndSync(Path tmpPath, ByteBuffer buf) throws IOException;
    }

    private final Path filePath;
    private final TempFileWriter tempFileWriter;
    private boolean closed;

    private FileSnapshotStore(Path filePath, TempFileWriter tempFileWriter) {
        this.filePath = filePath;
        this.tempFileWriter = tempFileWriter;
    }

    public static FileSnapshotStore open(Path filePath) {
        Objects.requireNonNull(filePath, "filePath must not be null");
        return new FileSnapshotStore(filePath, FileSnapshotStore::writeAndSyncTemp);
    }

    static FileSnapshotStore openForTest(Path filePath, TempFileWriter tempFileWriter) {
        Objects.requireNonNull(filePath, "filePath must not be null");
        Objects.requireNonNull(tempFileWriter, "tempFileWriter must not be null");
        return new FileSnapshotStore(filePath, tempFileWriter);
    }

    @Override
    public synchronized Optional<Snapshot> load() throws IOException {
        ensureOpen();
        if (!Files.exists(filePath)) {
            return Optional.empty();
        }

        byte[] raw = Files.readAllBytes(filePath);
        if (raw.length < MIN_FILE_SIZE) {
            throw new IOException("Corrupted snapshot file (too short: " + raw.length + " bytes): " + filePath);
        }

        ByteBuffer buf = ByteBuffer.wrap(raw).order(ByteOrder.BIG_ENDIAN);
        int magic = buf.getInt();
        if (magic != MAGIC) {
            throw new IOException(String.format(
                    "Corrupted snapshot file (bad magic 0x%08X): %s", magic, filePath));
        }

        int storedCrc = buf.getInt();
        int computedCrc = computeCrc32(raw, HEADER_SIZE, raw.length - HEADER_SIZE);
        if (computedCrc != storedCrc) {
            throw new IOException(String.format(
                    "Corrupted snapshot file (CRC mismatch stored=0x%08X, computed=0x%08X): %s",
                    storedCrc, computedCrc, filePath));
        }

        long lastIncludedIndex = buf.getLong();
        long lastIncludedTerm = buf.getLong();
        int dataLen = buf.getInt();
        if (lastIncludedIndex < 1 || lastIncludedTerm < 0 || dataLen < 0 || buf.remaining() != dataLen) {
            throw new IOException("Corrupted snapshot metadata (index=" + lastIncludedIndex
                    + ", term=" + lastIncludedTerm + ", dataLen=" + dataLen
                    + ", remaining=" + buf.remaining() + "): " + filePath);
        }

        byte[] data = new byte[dataLen];
        buf.get(data);
        return Optional.of(new Snapshot(lastIncludedIndex, lastIncludedTerm, data));
    }

    @Override
    public synchronized void save(Snapshot snapshot) throws IOException {
        ensureOpen();
        Objects.requireNonNull(snapshot, "snapshot must not be null");

        Path parent = filePath.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        byte[] data = snapshot.data();
        int bodySize = MIN_BODY_SIZE + data.length;
        ByteBuffer buf = ByteBuffer.allocate(HEADER_SIZE + bodySize).order(ByteOrder.BIG_ENDIAN);

        buf.position(HEADER_SIZE);
        buf.putLong(snapshot.lastIncludedIndex());
        buf.putLong(snapshot.lastIncludedTerm());
        buf.putInt(data.length);
        buf.put(data);

        int crc = computeCrc32(buf.array(), HEADER_SIZE, bodySize);
        buf.position(0);
        buf.putInt(MAGIC);
        buf.putInt(crc);
        buf.position(0);

        Path tmpPath = filePath.resolveSibling(filePath.getFileName().toString() + ".tmp");
        try {
            tempFileWriter.writeAndSync(tmpPath, buf);
            Files.move(tmpPath, filePath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException | RuntimeException e) {
            try {
                Files.deleteIfExists(tmpPath);
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
        if (parent != null) {
            syncDirectory(parent);
        }
    }

    private static void writeAndSyncTemp(Path tmpPath, ByteBuffer buf) throws IOException {
        try (FileChannel ch = FileChannel.open(
                tmpPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            while (buf.hasRemaining()) {
                int written = ch.write(buf);
                if (written <= 0) {
                    throw new IOException("FileChannel.write made no progress writing " + tmpPath);
                }
            }
            ch.force(true);
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("FileSnapshotStore is closed: " + filePath);
        }
    }

    private static int computeCrc32(byte[] data, int offset, int length) {
        CRC32 crc32 = new CRC32();
        crc32.update(data, offset, length);
        return (int) crc32.getValue();
    }

    private static void syncDirectory(Path dir) throws IOException {
        try (FileChannel dirChannel = FileChannel.open(dir, StandardOpenOption.READ)) {
            dirChannel.force(true);
        } catch (AccessDeniedException | UnsupportedOperationException ignored) {
            // Some filesystems/platforms do not support opening directories via FileChannel.
        }
    }
}
