package com.raftlog.bench;

import com.raftlog.storage.LogEntry;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Fast smoke tests verifying JMH benchmark methods execute cleanly without running full JMH trials.
 */
class BenchSmokeTest {

    @Test
    void recordCodecBenchmarkMethodsRunCleanly() {
        RecordCodecBenchmark bench = new RecordCodecBenchmark();
        bench.payloadBytes = 256;
        bench.setup();

        assertThat(bench.encodeIntoReusableBuffer()).isEqualTo(24 + 256);
        LogEntry decoded = bench.decodeWithCrcVerification();
        assertThat(decoded.index()).isEqualTo(12345L);
        assertThat(decoded.payloadLength()).isEqualTo(256);
    }

    @Test
    void segmentedWalBenchmarkMethodsRunCleanly() throws Exception {
        SegmentedWalBenchmark bench = new SegmentedWalBenchmark();

        SegmentedWalBenchmark.WriteState writeState = new SegmentedWalBenchmark.WriteState();
        writeState.payloadBytes = 128;
        writeState.batchSize = 8;
        writeState.setup();
        try {
            assertThat(bench.appendSingleWithFsync(writeState)).isEqualTo(1L);
            assertThat(bench.appendBatchWithSingleFsync(writeState)).isEqualTo(9L);
            assertThat(bench.appendSingleWithoutFsync(writeState)).isEqualTo(1L);
        } finally {
            writeState.tearDown();
        }

        SegmentedWalBenchmark.ReadState readState = new SegmentedWalBenchmark.ReadState();
        readState.setup();
        try {
            Optional<LogEntry> read = bench.randomPointReadAcrossSegments(readState);
            assertThat(read).isPresent();
            assertThat(read.orElseThrow().payloadLength()).isEqualTo(256);
        } finally {
            readState.tearDown();
        }
    }
}
