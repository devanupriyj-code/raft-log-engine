package com.raftlog.chaos;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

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
}
