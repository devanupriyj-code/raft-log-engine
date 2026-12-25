package com.raftlog.raft;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.Optional;
import java.util.zip.CRC32;

/**
 * Crash-safe file-backed {@link RaftStateStore}.
 *
 * <p>Writes a Big-Endian CRC32-protected binary file via write-to-temp, {@code fsync}, atomic
 * rename, and parent-directory {@code fsync} so power loss can never leave a partially written
 * term or vote on disk.
 *
 * <pre>
 * +---------------+---------------+---------------+-------------------+----------------------+
 * |  magic (4 B)  |  crc32 (4 B)  |   term (8 B)  | votedForLen (4 B) | votedFor UTF-8 (N B) |
 * +---------------+---------------+---------------+-------------------+----------------------+
 *                                  |<------------------ covered by CRC32 ------------------->|
 * </pre>
 */
public final class FileRaftStateStore implements RaftStateStore {

    private static final int MAGIC = 0x52465354; // "RFST"
    private static final int HEADER_SIZE = Integer.BYTES + Integer.BYTES;
    private static final int MIN_BODY_SIZE = Long.BYTES + Integer.BYTES;
    private static final int MIN_FILE_SIZE = HEADER_SIZE + MIN_BODY_SIZE;

    @FunctionalInterface
    interface TempFileWriter {
        void writeAndSync(Path tmpPath, ByteBuffer buf) throws IOException;
    }

    private final Path filePath;
    private final TempFileWriter tempFileWriter;
    private boolean closed;

    private FileRaftStateStore(Path filePath, TempFileWriter tempFileWriter) {
        this.filePath = filePath;
        this.tempFileWriter = tempFileWriter;
    }

    public static FileRaftStateStore open(Path filePath) {
        Objects.requireNonNull(filePath, "filePath must not be null");
        return new FileRaftStateStore(filePath, FileRaftStateStore::writeAndSyncTemp);
    }

    static FileRaftStateStore openForTest(Path filePath, TempFileWriter tempFileWriter) {
        Objects.requireNonNull(filePath, "filePath must not be null");
        Objects.requireNonNull(tempFileWriter, "tempFileWriter must not be null");
        return new FileRaftStateStore(filePath, tempFileWriter);
    }

    @Override
    public synchronized RaftState load() throws IOException {
        ensureOpen();
        if (!Files.exists(filePath)) {
            return RaftState.INITIAL;
        }

        byte[] raw = Files.readAllBytes(filePath);
        if (raw.length < MIN_FILE_SIZE) {
            throw new IOException("Corrupted Raft state file (too short: " + raw.length + " bytes): " + filePath);
        }

        ByteBuffer buf = ByteBuffer.wrap(raw).order(ByteOrder.BIG_ENDIAN);
        int magic = buf.getInt();
        if (magic != MAGIC) {
            throw new IOException(String.format("Corrupted Raft state file (bad magic 0x%08X): %s", magic, filePath));
        }
        int storedCrc = buf.getInt();
        int computedCrc = computeCrc32(raw, HEADER_SIZE, raw.length - HEADER_SIZE);
        if (computedCrc != storedCrc) {
            throw new IOException(String.format(
                    "Corrupted Raft state file (CRC mismatch stored=0x%08X, computed=0x%08X): %s",
                    storedCrc, computedCrc, filePath));
        }

        long term = buf.getLong();
        int votedForLen = buf.getInt();
        if (term < 0 || votedForLen < 0 || buf.remaining() != votedForLen) {
            throw new IOException("Corrupted Raft state payload (term=" + term
                    + ", votedForLen=" + votedForLen + ", remaining=" + buf.remaining() + "): " + filePath);
        }

        Optional<String> votedFor;
        if (votedForLen == 0) {
            votedFor = Optional.empty();
        } else {
            byte[] idBytes = new byte[votedForLen];
            buf.get(idBytes);
            String candidateId = new String(idBytes, StandardCharsets.UTF_8);
            if (candidateId.isBlank()) {
                throw new IOException("Corrupted Raft state file (blank votedFor): " + filePath);
            }
            votedFor = Optional.of(candidateId);
        }

        return new RaftState(term, votedFor);
    }

    @Override
    public synchronized void save(RaftState state) throws IOException {
        ensureOpen();
        Objects.requireNonNull(state, "state must not be null");

        Path parent = filePath.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        byte[] votedForBytes = state.votedFor()
                .map(id -> id.getBytes(StandardCharsets.UTF_8))
                .orElseGet(() -> new byte[0]);
        int bodySize = MIN_BODY_SIZE + votedForBytes.length;
        ByteBuffer buf = ByteBuffer.allocate(HEADER_SIZE + bodySize).order(ByteOrder.BIG_ENDIAN);

        buf.position(HEADER_SIZE);
        buf.putLong(state.currentTerm());
        buf.putInt(votedForBytes.length);
        buf.put(votedForBytes);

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
            throw new IllegalStateException("FileRaftStateStore is closed: " + filePath);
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
