package com.raftlog.storage;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LogEntryTest {

    @Test
    void defensivelyCopiesPayloadOnConstructionAndRead() {
        byte[] original = new byte[]{1, 2, 3, 4};
        LogEntry entry = new LogEntry(3L, 10L, original);

        // Mutating caller's original array must not affect the entry
        original[0] = 99;
        assertThat(entry.payload()).containsExactly(1, 2, 3, 4);

        // Mutating the array returned by payload() must not affect the entry
        byte[] readBack = entry.payload();
        readBack[1] = 88;
        assertThat(entry.payload()).containsExactly(1, 2, 3, 4);
    }

    @Test
    void usesValueEqualityForPayloadBytes() {
        LogEntry first = new LogEntry(2L, 5L, new byte[]{10, 20, 30});
        LogEntry second = new LogEntry(2L, 5L, new byte[]{10, 20, 30});
        LogEntry different = new LogEntry(2L, 5L, new byte[]{10, 20, 31});

        assertThat(first).isEqualTo(second);
        assertThat(first.hashCode()).isEqualTo(second.hashCode());
        assertThat(first).isNotEqualTo(different);
    }

    @Test
    void allowsEmptyPayloadForRaftNoOpEntry() {
        LogEntry noOp = new LogEntry(1L, 1L, new byte[0]);
        assertThat(noOp.payloadLength()).isZero();
        assertThat(noOp.payload()).isEmpty();
    }

    @Test
    void rejectsInvalidArguments() {
        assertThatThrownBy(() -> new LogEntry(-1L, 1L, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("term");

        assertThatThrownBy(() -> new LogEntry(1L, 0L, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("index");

        assertThatThrownBy(() -> new LogEntry(1L, 1L, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("payload");
    }
}
