package com.raftlog.chaos;

import com.raftlog.raft.AppendEntriesRequest;
import com.raftlog.raft.AppendEntriesResponse;
import com.raftlog.raft.FileRaftStateStore;
import com.raftlog.raft.RaftConfig;
import com.raftlog.raft.RaftNode;
import com.raftlog.raft.RaftTransport;
import com.raftlog.raft.RequestVoteRequest;
import com.raftlog.raft.RequestVoteResponse;
import com.raftlog.storage.LogEntry;
import com.raftlog.storage.SegmentedWal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Phase 3 TDD tests for the deterministic fault-injection chaos simulator ({@code chaos} module).
 *
 * <p>Exercises a 5-node Raft cluster backed by real {@code SegmentedWal} and
 * {@code FileRaftStateStore} instances under seeded network partitions, packet drops, message
 * reordering/duplication, and node crash/restart cycles, continuously verifying Raft's three core
 * safety invariants: Election Safety, Log Matching, and State Machine Safety.
 */
class RaftChaosSimulatorTest {

    @TempDir
    Path tempDir;

    @Test
    void preservesAllRaftSafetyInvariantsUnderPartitionsDropsAndNodeRestarts() throws Exception {
        ChaosConfig config = new ChaosConfig(
                5,                 // 5-node cluster (tolerates 2 simultaneous failures)
                2026_0301L,        // deterministic seed
                0.15,              // 15% packet drop rate
                0.10,              // 10% packet duplication/reordering rate
                150                // simulation steps with random partitions & restarts
        );

        try (ChaosCluster cluster = ChaosCluster.create(tempDir.resolve("chaos-5node"), config)) {
            ChaosReport report = cluster.runFaultSimulation();

            // Safety: zero invariant violations across the entire chaotic run
            assertThat(report.electionSafetyViolations()).isZero();
            assertThat(report.logMatchingViolations()).isZero();
            assertThat(report.stateMachineSafetyViolations()).isZero();

            // Liveness: once faults heal, cluster elects a leader, commits writes, and converges all nodes
            cluster.healAllFaults();
            cluster.stabilizeAndVerifyConvergence(25);

            assertThat(cluster.activeLeaderCount()).isEqualTo(1);
            assertThat(cluster.committedCount()).isGreaterThan(0);
            assertThat(cluster.allNodesHaveIdenticalAppliedLogs()).isTrue();
        }
    }

    @Test
    void reproducesIdenticalTraceForSameRandomSeed() throws Exception {
        ChaosConfig config = new ChaosConfig(3, 987654321L, 0.20, 0.15, 60);

        ChaosReport firstRun;
        try (ChaosCluster c1 = ChaosCluster.create(tempDir.resolve("seed-run-1"), config)) {
            firstRun = c1.runFaultSimulation();
        }

        ChaosReport secondRun;
        try (ChaosCluster c2 = ChaosCluster.create(tempDir.resolve("seed-run-2"), config)) {
            secondRun = c2.runFaultSimulation();
        }

        assertThat(firstRun).isEqualTo(secondRun);
        assertThat(firstRun.electionSafetyViolations()).isZero();
        assertThat(firstRun.logMatchingViolations()).isZero();
        assertThat(firstRun.stateMachineSafetyViolations()).isZero();
    }

    @Test
    void invariantCheckerFlagsBothCommittedTermMismatchAndPayloadMismatch() throws Exception {
        RaftTransport noopTransport = new RaftTransport() {
            @Override
            public CompletableFuture<RequestVoteResponse> sendRequestVote(
                    String peerId, RequestVoteRequest request) {
                return CompletableFuture.completedFuture(new RequestVoteResponse(request.term(), false));
            }

            @Override
            public CompletableFuture<AppendEntriesResponse> sendAppendEntries(
                    String peerId, AppendEntriesRequest request) {
                return CompletableFuture.completedFuture(new AppendEntriesResponse(request.term(), false, 0L));
            }

            @Override
            public void close() {
            }
        };

        RaftConfig cfgA = new RaftConfig(
                "n1", List.of("n2"), Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50));
        RaftConfig cfgB = new RaftConfig(
                "n2", List.of("n1"), Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50));
        RaftConfig cfgC = new RaftConfig(
                "n3", List.of("n1"), Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50));

        try (RaftNode a = new RaftNode(
                cfgA,
                SegmentedWal.open(tempDir.resolve("inv-a-wal")),
                FileRaftStateStore.open(tempDir.resolve("inv-a-state.bin")),
                noopTransport,
                entry -> {});
             RaftNode b = new RaftNode(
                     cfgB,
                     SegmentedWal.open(tempDir.resolve("inv-b-wal")),
                     FileRaftStateStore.open(tempDir.resolve("inv-b-state.bin")),
                     noopTransport,
                     entry -> {});
             RaftNode c = new RaftNode(
                     cfgC,
                     SegmentedWal.open(tempDir.resolve("inv-c-wal")),
                     FileRaftStateStore.open(tempDir.resolve("inv-c-state.bin")),
                     noopTransport,
                     entry -> {})) {

            byte[] x = "x".getBytes(StandardCharsets.UTF_8);
            byte[] y = "y".getBytes(StandardCharsets.UTF_8);

            // Node A commits (index=1, term=1, "x")
            a.handleAppendEntries(new AppendEntriesRequest(1L, "n0", 0L, 0L, List.of(new LogEntry(1L, 1L, x)), 1L));
            // Node B commits (index=1, term=2, "y") -> DIFFERENT TERM at same committed index!
            b.handleAppendEntries(new AppendEntriesRequest(2L, "n0", 0L, 0L, List.of(new LogEntry(2L, 1L, y)), 1L));
            // Node C commits (index=1, term=1, "y") -> SAME TERM, different payload!
            c.handleAppendEntries(new AppendEntriesRequest(1L, "n0", 0L, 0L, List.of(new LogEntry(1L, 1L, y)), 1L));

            assertThat(ChaosCluster.countCommittedLogMatchingViolations(List.of(a, a))).isZero();
            assertThat(ChaosCluster.countCommittedLogMatchingViolations(List.of(a, b))).isEqualTo(1);
            assertThat(ChaosCluster.countCommittedLogMatchingViolations(List.of(a, c))).isEqualTo(1);
            assertThat(ChaosCluster.countCommittedLogMatchingViolations(List.of(b, c))).isEqualTo(1);
        }
    }
}
