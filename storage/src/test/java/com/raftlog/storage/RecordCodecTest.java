package com.raftlog.storage;

import com.raftlog.storage.CorruptedRecordException.Reason;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RecordCodecTest {

    @Test
    void roundTripsStandardEntry() {
        byte[] payload = "SET user:42 active".getBytes(StandardCharsets.UTF_8);
        LogEntry expected = new LogEntry(7L, 1024L, payload);

        ByteBuffer encoded = RecordCodec.encode(expected);
        assertThat(encoded.remaining()).isEqualTo(RecordCodec.FIXED_OVERHEAD + payload.length);

        LogEntry decoded = RecordCodec.decode(encoded);
        assertThat(decoded).isEqualTo(expected);
        assertThat(encoded.hasRemaining()).isFalse();
    }

    @Test
    void roundTripsEmptyPayloadAndFullBinaryRange() {
        LogEntry empty = new LogEntry(0L, 1L, new byte[0]);
        assertThat(RecordCodec.decode(RecordCodec.encode(empty))).isEqualTo(empty);

        byte[] allBytes = new byte[256];
        for (int i = 0; i < 256; i++) {
            allBytes[i] = (byte) i;
        }
        LogEntry binary = new LogEntry(Long.MAX_VALUE, Long.MAX_VALUE, allBytes);
        assertThat(RecordCodec.decode(RecordCodec.encode(binary))).isEqualTo(binary);
    }

    @Test
    void verifiesExactBigEndianWireLayout() {
        byte[] payload = new byte[]{0x0A, 0x0B, 0x0C};
        LogEntry entry = new LogEntry(5L, 99L, payload);

        ByteBuffer buf = RecordCodec.encode(entry);
        assertThat(buf.order()).isEqualTo(ByteOrder.BIG_ENDIAN);

        int length = buf.getInt();
        int crc = buf.getInt();
        long term = buf.getLong();
        long index = buf.getLong();
        byte[] readPayload = new byte[3];
        buf.get(readPayload);

        assertThat(length).isEqualTo(RecordCodec.METADATA_SIZE + payload.length);
        assertThat(term).isEqualTo(5L);
        assertThat(index).isEqualTo(99L);
        assertThat(readPayload).containsExactly(0x0A, 0x0B, 0x0C);

        // Independently verify CRC32 over [term][index][payload]
        CRC32 expectedCrc = new CRC32();
        expectedCrc.update(buf.slice(RecordCodec.PREFIX_SIZE, length));
        assertThat(crc).isEqualTo((int) expectedCrc.getValue());
    }

    @Test
    void encodesAndDecodesMultipleSequentialFramesInSingleBuffer() {
        List<LogEntry> entries = List.of(
                new LogEntry(1L, 1L, "first".getBytes(StandardCharsets.UTF_8)),
                new LogEntry(1L, 2L, new byte[0]),
                new LogEntry(2L, 3L, "third-entry-payload".getBytes(StandardCharsets.UTF_8))
        );

        int totalSize = entries.stream().mapToInt(RecordCodec::encodedSize).sum();
        // Deliberately use LITTLE_ENDIAN on the caller buffer to verify wire-order independence.
        ByteBuffer stream = ByteBuffer.allocate(totalSize).order(ByteOrder.LITTLE_ENDIAN);
        for (LogEntry entry : entries) {
            RecordCodec.encodeInto(entry, stream);
        }
        stream.flip();

        List<LogEntry> decoded = new ArrayList<>();
        while (stream.hasRemaining()) {
            decoded.add(RecordCodec.decode(stream));
        }

        assertThat(decoded).containsExactlyElementsOf(entries);
    }

    @ParameterizedTest(name = "detects bit-flip at byte offset {0}")
    @ValueSource(ints = {4, 7, 8, 15, 16, 23, 24, 28})
    void detectsSingleBitFlipInCrcMetadataOrPayload(int corruptOffset) {
        LogEntry entry = new LogEntry(12L, 345L, "hello-raft".getBytes(StandardCharsets.UTF_8));
        ByteBuffer encoded = RecordCodec.encode(entry);

        // Flip a single bit at the specified offset
        encoded.put(corruptOffset, (byte) (encoded.get(corruptOffset) ^ 0x01));

        int initialPosition = encoded.position();
        assertThatThrownBy(() -> RecordCodec.decode(encoded))
                .isInstanceOf(CorruptedRecordException.class)
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.CRC_MISMATCH);

        // Failed decode must not advance buffer position
        assertThat(encoded.position()).isEqualTo(initialPosition);
    }

    @Test
    void detectsTruncatedHeader() {
        ByteBuffer partial = ByteBuffer.wrap(new byte[]{0, 0, 0, 20, 1, 2, 3});
        assertThatThrownBy(() -> RecordCodec.decode(partial))
                .isInstanceOf(CorruptedRecordException.class)
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.TRUNCATED_HEADER);
        assertThat(partial.position()).isZero();
    }

    @Test
    void detectsTruncatedBody() {
        LogEntry entry = new LogEntry(3L, 42L, "complete-payload".getBytes(StandardCharsets.UTF_8));
        ByteBuffer encoded = RecordCodec.encode(entry);
        // Simulate crash before the final byte was flushed
        encoded.limit(encoded.limit() - 1);

        assertThatThrownBy(() -> RecordCodec.decode(encoded))
                .isInstanceOf(CorruptedRecordException.class)
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.TRUNCATED_BODY);
        assertThat(encoded.position()).isZero();
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 15, RecordCodec.MAX_BODY_LENGTH + 1, Integer.MAX_VALUE})
    void rejectsOutOfBoundsBodyLength(int badLength) {
        ByteBuffer buf = ByteBuffer.allocate(RecordCodec.FIXED_OVERHEAD).order(ByteOrder.BIG_ENDIAN);
        buf.putInt(badLength);
        buf.putInt(0);
        buf.flip();

        assertThatThrownBy(() -> RecordCodec.decode(buf))
                .isInstanceOf(CorruptedRecordException.class)
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.INVALID_LENGTH);
    }

    @Test
    void rejectsValidCrcFrameWithInvalidRaftMetadata() {
        ByteBuffer buf = ByteBuffer.allocate(RecordCodec.FIXED_OVERHEAD).order(ByteOrder.BIG_ENDIAN);
        buf.position(RecordCodec.PREFIX_SIZE);
        buf.putLong(1L); // valid term
        buf.putLong(0L); // invalid index (< 1)

        CRC32 crc32 = new CRC32();
        crc32.update(buf.slice(RecordCodec.PREFIX_SIZE, RecordCodec.METADATA_SIZE));

        buf.position(0);
        buf.putInt(RecordCodec.METADATA_SIZE);
        buf.putInt((int) crc32.getValue());
        buf.position(0);

        assertThatThrownBy(() -> RecordCodec.decode(buf))
                .isInstanceOf(CorruptedRecordException.class)
                .extracting(e -> ((CorruptedRecordException) e).reason())
                .isEqualTo(Reason.INVALID_METADATA);
    }

    @Test
    void encodeIntoRejectsUndersizedDestinationBuffer() {
        LogEntry entry = new LogEntry(1L, 1L, new byte[10]);
        ByteBuffer tooSmall = ByteBuffer.allocate(RecordCodec.encodedSize(entry) - 1);

        assertThatThrownBy(() -> RecordCodec.encodeInto(entry, tooSmall))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
    }
}
