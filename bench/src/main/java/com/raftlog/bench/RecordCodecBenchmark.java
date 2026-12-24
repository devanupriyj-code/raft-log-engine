package com.raftlog.bench;

import com.raftlog.storage.LogEntry;
import com.raftlog.storage.RecordCodec;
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
import org.openjdk.jmh.annotations.Warmup;

import java.nio.ByteBuffer;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * JMH throughput benchmark for {@link RecordCodec} Big-Endian framing and CRC32 computation.
 *
 * <p>Run after {@code mvn package -DskipTests}:
 * <pre>{@code
 * java -jar bench/target/benchmarks.jar RecordCodecBenchmark
 * }</pre>
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Thread)
public class RecordCodecBenchmark {

    @Param({"64", "1024", "16384"})
    public int payloadBytes = 1024;

    private LogEntry entry;
    private ByteBuffer encodeTarget;
    private ByteBuffer encodedReadOnly;

    @Setup(Level.Trial)
    public void setup() {
        byte[] payload = new byte[payloadBytes];
        new Random(42L).nextBytes(payload);
        entry = new LogEntry(7L, 12345L, payload);
        encodeTarget = ByteBuffer.allocate(RecordCodec.encodedSize(entry));
        encodedReadOnly = RecordCodec.encode(entry);
    }

    @Benchmark
    public int encodeIntoReusableBuffer() {
        encodeTarget.clear();
        RecordCodec.encodeInto(entry, encodeTarget);
        return encodeTarget.position();
    }

    @Benchmark
    public LogEntry decodeWithCrcVerification() {
        encodedReadOnly.rewind();
        return RecordCodec.decode(encodedReadOnly);
    }
}
