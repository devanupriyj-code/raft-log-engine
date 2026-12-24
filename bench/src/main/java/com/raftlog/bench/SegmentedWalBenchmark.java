package com.raftlog.bench;

import com.raftlog.storage.LogEntry;
import com.raftlog.storage.SegmentedWal;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * JMH benchmark comparing {@link SegmentedWal} single-entry {@code fsync}, non-synced append,
 * batched {@code appendBatch} (amortized {@code fsync}), and random O(log S)+O(1) point reads.
 *
 * <p>Run with optional JFR profiling after {@code mvn package -DskipTests}:
 * <pre>{@code
 * java -jar bench/target/benchmarks.jar SegmentedWalBenchmark -prof jfr
 * }</pre>
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 1, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
public class SegmentedWalBenchmark {

    @State(Scope.Thread)
    public static class WriteState {
        @Param({"256", "4096"})
        public int payloadBytes = 256;

        @Param({"16", "64"})
        public int batchSize = 16;

        Path tempDir;
        SegmentedWal syncWal;
        SegmentedWal noSyncWal;
        byte[] payload;
        long syncIndex;
        long noSyncIndex;

        @Setup(Level.Iteration)
        public void setup() throws IOException {
            tempDir = Files.createTempDirectory("raft-wal-bench-write-");
            syncWal = SegmentedWal.open(tempDir.resolve("sync"), SegmentedWal.DEFAULT_MAX_SEGMENT_SIZE_BYTES, true);
            noSyncWal = SegmentedWal.open(tempDir.resolve("nosync"), SegmentedWal.DEFAULT_MAX_SEGMENT_SIZE_BYTES, false);
            payload = new byte[payloadBytes];
            new Random(99L).nextBytes(payload);
            syncIndex = 0L;
            noSyncIndex = 0L;
        }

        @TearDown(Level.Iteration)
        public void tearDown() throws IOException {
            if (syncWal != null) {
                syncWal.close();
            }
            if (noSyncWal != null) {
                noSyncWal.close();
            }
            deleteRecursively(tempDir);
        }
    }

    @State(Scope.Thread)
    public static class ReadState {
        private static final int PRELOADED_ENTRIES = 2_000;

        Path tempDir;
        SegmentedWal wal;
        Random rng;

        @Setup(Level.Trial)
        public void setup() throws IOException {
            tempDir = Files.createTempDirectory("raft-wal-bench-read-");
            // 64 KiB segments so 2,000 x ~280B entries span ~9 segments (exercising binary search)
            wal = SegmentedWal.open(tempDir.resolve("read-wal"), 64 * 1024L, false);
            byte[] payload = new byte[256];
            rng = new Random(7L);
            rng.nextBytes(payload);
            List<LogEntry> batch = new ArrayList<>(PRELOADED_ENTRIES);
            for (int i = 1; i <= PRELOADED_ENTRIES; i++) {
                batch.add(new LogEntry(1L, i, payload));
            }
            wal.appendBatch(batch);
            wal.sync();
        }

        @TearDown(Level.Trial)
        public void tearDown() throws IOException {
            if (wal != null) {
                wal.close();
            }
            deleteRecursively(tempDir);
        }
    }

    @Benchmark
    public long appendSingleWithFsync(WriteState state) throws IOException {
        state.syncIndex++;
        return state.syncWal.append(new LogEntry(1L, state.syncIndex, state.payload));
    }

    @Benchmark
    public long appendSingleWithoutFsync(WriteState state) throws IOException {
        state.noSyncIndex++;
        return state.noSyncWal.append(new LogEntry(1L, state.noSyncIndex, state.payload));
    }

    @Benchmark
    public long appendBatchWithSingleFsync(WriteState state) throws IOException {
        List<LogEntry> batch = new ArrayList<>(state.batchSize);
        for (int i = 0; i < state.batchSize; i++) {
            state.syncIndex++;
            batch.add(new LogEntry(1L, state.syncIndex, state.payload));
        }
        state.syncWal.appendBatch(batch);
        return state.syncIndex;
    }

    @Benchmark
    public Optional<LogEntry> randomPointReadAcrossSegments(ReadState state) throws IOException {
        long target = 1L + state.rng.nextInt(ReadState.PRELOADED_ENTRIES);
        return state.wal.read(target);
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(root)) {
            List<Path> paths = walk.sorted(Comparator.reverseOrder()).toList();
            for (Path p : paths) {
                Files.deleteIfExists(p);
            }
        }
    }
}
