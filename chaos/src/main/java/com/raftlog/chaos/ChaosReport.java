package com.raftlog.chaos;

/**
 * Deterministic summary report produced by {@link ChaosCluster#runFaultSimulation()}.
 */
public record ChaosReport(
        long seed,
        int stepsExecuted,
        int electionsTriggered,
        int proposalsSubmitted,
        int partitionsInjected,
        int nodeRestarts,
        int electionSafetyViolations,
        int logMatchingViolations,
        int stateMachineSafetyViolations) {
}
