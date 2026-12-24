package com.raftlog.chaos;

/**
 * Immutable configuration for a seeded deterministic {@link ChaosCluster} fault-injection run.
 *
 * @param nodeCount                number of Raft nodes in the simulated cluster ({@code >= 3})
 * @param seed                     deterministic PRNG seed for reproducible fault traces
 * @param dropRate                 probability in {@code [0.0, 1.0]} of dropping an RPC during fault injection
 * @param duplicateOrReorderRate   probability in {@code [0.0, 1.0]} of reordering or duplicating RPCs
 * @param simulationSteps          number of chaotic simulation steps to execute ({@code >= 1})
 */
public record ChaosConfig(
        int nodeCount,
        long seed,
        double dropRate,
        double duplicateOrReorderRate,
        int simulationSteps) {

    public ChaosConfig {
        if (nodeCount < 3) {
            throw new IllegalArgumentException("nodeCount must be >= 3, got: " + nodeCount);
        }
        if (dropRate < 0.0 || dropRate > 1.0) {
            throw new IllegalArgumentException("dropRate must be in [0.0, 1.0], got: " + dropRate);
        }
        if (duplicateOrReorderRate < 0.0 || duplicateOrReorderRate > 1.0) {
            throw new IllegalArgumentException(
                    "duplicateOrReorderRate must be in [0.0, 1.0], got: " + duplicateOrReorderRate);
        }
        if (simulationSteps < 1) {
            throw new IllegalArgumentException("simulationSteps must be >= 1, got: " + simulationSteps);
        }
    }
}
