package com.raftlog.storage;

import com.raftlog.storage.CorruptedRecordException.Reason;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;
import java.util.zip.CRC32;

/**
 * Pure Java NIO binary codec for WAL records using Big-Endian byte order.
 *
 * <pre>
 * +---------------+---------------+---------------+---------------+-------------------+
 * | length (4 B)  |  crc32 (4 B)  |   term (8 B)  |  index (8 B)  |  payload (N B)    |
 * +---------------+---------------+---------------+---------------+-------------------+
 * |<------- 8-byte prefix ------->|<----------------- length bytes ------------------>|
 *                                  |<------------- covered by CRC32 ----------------->|
 * </pre>
 */
public final class RecordCodec {

    /** Size of [length (4B)][crc32 (4B)] prefix in bytes. */
    public static final int PREFIX_SIZE = Integer.BYTES + Integer.BYTES;

    /** Size of [term (8B)][index (8B)] metadata in bytes. */
    public static final int METADATA_SIZE = Long.BYTES + Long.BYTES;

    /** Fixed framing overhead per record (24 bytes). */
    public static final int FIXED_OVERHEAD = PREFIX_SIZE + METADATA_SIZE;

    /** Maximum permitted payload size (16 MiB) to guard against OOM on corrupted length fields. */
    public static final int MAX_PAYLOAD_BYTES = 16 * 1024 * 1024;

    /** Maximum permitted body length ([term][index][payload]). */
    public static final int MAX_BODY_LENGTH = METADATA_SIZE + MAX_PAYLOAD_BYTES;

    private RecordCodec() {
    }

    /**
     * Returns the exact encoded frame size in bytes for the given entry.
     */
    public static int encodedSize(LogEntry entry) {
        Objects.requireNonNull(entry, "entry must not be null");
        validatePayloadLength(entry.payloadLength());
        return FIXED_OVERHEAD + entry.payloadLength();
    }

    /**
     * Encodes a {@link LogEntry} into a newly allocated Big-Endian {@link ByteBuffer}
     * flipped and ready to read (e.g., write to a {@code FileChannel}).
     */
    public static ByteBuffer encode(LogEntry entry) {
        int totalSize = encodedSize(entry);
        ByteBuffer buffer = ByteBuffer.allocate(totalSize).order(ByteOrder.BIG_ENDIAN);
        encodeInto(entry, buffer);
        buffer.flip();
        return buffer;
    }

    /**
     * Encodes a {@link LogEntry} into {@code destination} starting at its current position,
     * advancing {@code destination.position()} by {@link #encodedSize(LogEntry)} bytes.
     *
     * <p>The encoded bytes are always written in Big-Endian order regardless of the
     * destination buffer's byte order.
     */
    public static void encodeInto(LogEntry entry, ByteBuffer destination) {
        Objects.requireNonNull(entry, "entry must not be null");
        Objects.requireNonNull(destination, "destination must not be null");

        byte[] payload = entry.payloadUnsafe();
        validatePayloadLength(payload.length);

        int bodyLength = METADATA_SIZE + payload.length;
        int totalSize = PREFIX_SIZE + bodyLength;
        if (destination.remaining() < totalSize) {
            throw new IllegalArgumentException(
                    "Destination buffer too small: required " + totalSize
                            + " bytes, remaining " + destination.remaining());
        }

        int startPos = destination.position();
        ByteBuffer view = destination.duplicate().order(ByteOrder.BIG_ENDIAN);

        // Write body first so we can compute CRC32 over the contiguous [term][index][payload] slice.
        int bodyStart = startPos + PREFIX_SIZE;
        view.position(bodyStart);
        view.putLong(entry.term());
        view.putLong(entry.index());
        view.put(payload);

        int crc = computeCrc32(view, bodyStart, bodyLength);

        view.position(startPos);
        view.putInt(bodyLength);
        view.putInt(crc);

        destination.position(startPos + totalSize);
    }

    /**
     * Validates a decoded 4-byte {@code length} prefix before allocating a read buffer.
     *
     * @throws CorruptedRecordException with {@link Reason#INVALID_LENGTH} if out of bounds
     */
    public static int validateBodyLength(int bodyLength) {
        if (bodyLength < METADATA_SIZE || bodyLength > MAX_BODY_LENGTH) {
            throw new CorruptedRecordException(
                    Reason.INVALID_LENGTH,
                    "Invalid record body length: " + bodyLength
                            + " (valid range: [" + METADATA_SIZE + ", " + MAX_BODY_LENGTH + "])");
        }
        return bodyLength;
    }

    /**
     * Decodes a single framed {@link LogEntry} from {@code source} starting at its current
     * position.
     *
     * <p>On success, {@code source.position()} advances past the consumed frame. On failure,
     * {@code source.position()} is left unchanged and {@link CorruptedRecordException} is thrown.
     */
    public static LogEntry decode(ByteBuffer source) {
        Objects.requireNonNull(source, "source must not be null");

        int startPos = source.position();
        int remaining = source.remaining();
        if (remaining < PREFIX_SIZE) {
            throw new CorruptedRecordException(
                    Reason.TRUNCATED_HEADER,
                    "Incomplete frame prefix: expected " + PREFIX_SIZE
                            + " bytes, found " + remaining);
        }

        ByteBuffer view = source.duplicate().order(ByteOrder.BIG_ENDIAN);
        int bodyLength = validateBodyLength(view.getInt());
        int storedCrc = view.getInt();

        int bodyRemaining = view.remaining();
        if (bodyRemaining < bodyLength) {
            throw new CorruptedRecordException(
                    Reason.TRUNCATED_BODY,
                    "Incomplete frame body: expected " + bodyLength
                            + " bytes, found " + bodyRemaining);
        }

        int bodyStart = startPos + PREFIX_SIZE;
        int computedCrc = computeCrc32(view, bodyStart, bodyLength);
        if (computedCrc != storedCrc) {
            throw new CorruptedRecordException(
                    Reason.CRC_MISMATCH,
                    String.format("CRC32 mismatch: stored=0x%08X, computed=0x%08X",
                            storedCrc, computedCrc));
        }

        long term = view.getLong();
        long index = view.getLong();
        if (term < 0 || index < 1) {
            throw new CorruptedRecordException(
                    Reason.INVALID_METADATA,
                    "Invalid record metadata: term=" + term + ", index=" + index);
        }

        byte[] payload = new byte[bodyLength - METADATA_SIZE];
        view.get(payload);

        source.position(startPos + PREFIX_SIZE + bodyLength);
        return new LogEntry(term, index, payload);
    }

    private static void validatePayloadLength(int payloadLength) {
        if (payloadLength > MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException(
                    "Payload exceeds max size of " + MAX_PAYLOAD_BYTES
                            + " bytes: " + payloadLength);
        }
    }

    private static int computeCrc32(ByteBuffer buffer, int offset, int length) {
        CRC32 crc32 = new CRC32();
        crc32.update(buffer.slice(offset, length));
        return (int) crc32.getValue();
    }
}
