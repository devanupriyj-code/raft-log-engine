package com.raftlog.chaos;

import com.raftlog.raft.AppendEntriesRequest;
import com.raftlog.raft.AppendEntriesResponse;
import com.raftlog.raft.FileRaftStateStore;
import com.raftlog.raft.InstallSnapshotRequest;
import com.raftlog.raft.InstallSnapshotResponse;
import com.raftlog.raft.RaftConfig;
import com.raftlog.raft.RaftNode;
import com.raftlog.raft.RaftRole;
import com.raftlog.raft.RaftStateStore;
import com.raftlog.raft.RaftTransport;
import com.raftlog.raft.RequestVoteRequest;
import com.raftlog.raft.RequestVoteResponse;
import com.raftlog.storage.LogEntry;
import com.raftlog.storage.SegmentedWal;
import com.raftlog.storage.WriteAheadLog;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;

/**
 * Deterministic fault-injection Raft cluster simulator backed by real on-disk
 * {@link SegmentedWal} and {@link FileRaftStateStore} instances.
 *
 * <p>Uses a single seeded {@link Random} and an explicit deterministic RPC queue (no background
 * threads) so identical seeds replay bit-for-bit identical fault traces.
 */
public final class ChaosCluster implements AutoCloseable {

    private static final long CHAOS_MAX_SEGMENT_BYTES = 256L;

    private final Path baseDir;
    private final ChaosConfig config;
    private final Random rng;
    private final List<String> nodeIds;
    private final Map<String, RaftNode> nodes = new LinkedHashMap<>();
    private final Map<String, List<LogEntry>> appliedByNode = new LinkedHashMap<>();
    private final Set<String> isolatedNodes = new LinkedHashSet<>();
    private final List<Runnable> pendingDeliveries = new ArrayList<>();

    // Safety invariant trackers
    private final Map<Long, String> leaderByTerm = new TreeMap<>();
    private final Map<Long, byte[]> globalAppliedByIndex = new TreeMap<>();
    private int electionSafetyViolations;
    private int logMatchingViolations;
    private int stateMachineSafetyViolations;

    private boolean faultsHealed;
    private int proposalSeq;

    private ChaosCluster(Path baseDir, ChaosConfig config) throws IOException {
        this.baseDir = baseDir;
        this.config = config;
        this.rng = new Random(config.seed());
        this.nodeIds = new ArrayList<>(config.nodeCount());
        Files.createDirectories(baseDir);

        for (int i = 1; i <= config.nodeCount(); i++) {
            String id = "n" + i;
            nodeIds.add(id);
            appliedByNode.put(id, new ArrayList<>());
        }
        for (String id : nodeIds) {
            nodes.put(id, startNode(id));
        }
    }

    public static ChaosCluster create(Path baseDir, ChaosConfig config) throws IOException {
        Objects.requireNonNull(baseDir, "baseDir must not be null");
        Objects.requireNonNull(config, "config must not be null");
        return new ChaosCluster(baseDir, config);
    }

    /**
     * Executes {@link ChaosConfig#simulationSteps()} deterministic fault-injection steps,
     * checking Raft Election Safety, Log Matching, and State Machine Safety after every step.
     */
    public ChaosReport runFaultSimulation() throws IOException {
        int electionsTriggered = 0;
        int proposalsSubmitted = 0;
        int partitionsInjected = 0;
        int nodeRestarts = 0;

        for (int step = 0; step < config.simulationSteps(); step++) {
            int action = rng.nextInt(100);

            if (action < 20) {
                // Trigger election on a random live non-leader (or random live node)
                RaftNode target = pickRandomLiveNode();
                if (target != null) {
                    target.startElection();
                    electionsTriggered++;
                }
            } else if (action < 50) {
                // Replicate / heartbeat from all live leaders
                for (RaftNode node : liveNodes()) {
                    if (node.role() == RaftRole.LEADER) {
                        node.sendHeartbeats();
                    }
                }
            } else if (action < 75) {
                // Submit client write to a live leader (if any) and trigger replication
                RaftNode leader = pickRandomLiveLeader();
                if (leader != null) {
                    proposalSeq++;
                    leader.propose(("chaos-cmd-" + proposalSeq).getBytes(StandardCharsets.UTF_8));
                    leader.sendHeartbeats();
                    proposalsSubmitted++;
                }
            } else if (action < 90) {
                // Toggle isolation partition on a random node
                String targetId = nodeIds.get(rng.nextInt(nodeIds.size()));
                if (isolatedNodes.contains(targetId)) {
                    isolatedNodes.remove(targetId);
                } else if (isolatedNodes.size() < config.nodeCount() / 2) {
                    isolatedNodes.add(targetId);
                    partitionsInjected++;
                }
            } else {
                // Crash and restart a random node from disk
                String targetId = nodeIds.get(rng.nextInt(nodeIds.size()));
                restartNode(targetId);
                nodeRestarts++;
            }

            deliverQueuedMessages(32);
            checkSafetyInvariants();
        }

        return new ChaosReport(
                config.seed(),
                config.simulationSteps(),
                electionsTriggered,
                proposalsSubmitted,
                partitionsInjected,
                nodeRestarts,
                electionSafetyViolations,
                logMatchingViolations,
                stateMachineSafetyViolations);
    }

    /**
     * Clears all network partitions, disables packet drops/reordering, and restarts any crashed nodes.
     */
    public void healAllFaults() throws IOException {
        faultsHealed = true;
        isolatedNodes.clear();
        for (String id : nodeIds) {
            if (nodes.get(id) == null) {
                nodes.put(id, startNode(id));
            }
        }
        deliverAllQueuedMessages();
    }

    /**
     * Drives the healed cluster until a single leader is elected, a new command commits, and all
     * nodes converge on the exact same applied state machine log.
     */
    public void stabilizeAndVerifyConvergence(int maxRounds) throws IOException {
        deliverAllQueuedMessages();
        boolean convergenceProposed = false;

        for (int round = 0; round < maxRounds; round++) {
            // If no leader (e.g., an old leader just stepped down upon discovering a higher-term peer),
            // trigger an election on the most up-to-date node.
            if (activeLeaderCount() != 1) {
                for (int attempt = 0; attempt < 5 && activeLeaderCount() != 1; attempt++) {
                    selectMostUpToDateNode().startElection();
                    deliverAllQueuedMessages();
                }
            }

            // Send heartbeats first so any higher-term peer causes an immediate step-down before proposing
            for (RaftNode node : liveNodes()) {
                if (node.role() == RaftRole.LEADER) {
                    node.sendHeartbeats();
                }
            }
            deliverAllQueuedMessages();

            if (activeLeaderCount() == 1 && !convergenceProposed) {
                RaftNode leader = findSingleLeader();
                proposalSeq++;
                leader.propose(("chaos-converge-" + proposalSeq).getBytes(StandardCharsets.UTF_8));
                convergenceProposed = true;
                leader.sendHeartbeats();
                deliverAllQueuedMessages();
            }

            checkSafetyInvariants();
            if (activeLeaderCount() == 1 && allNodesConverged()) {
                break;
            }
        }
    }

    public int activeLeaderCount() {
        int count = 0;
        for (RaftNode node : liveNodes()) {
            if (node.role() == RaftRole.LEADER) {
                count++;
            }
        }
        return count;
    }

    public long committedCount() {
        long maxCommit = 0L;
        for (RaftNode node : liveNodes()) {
            maxCommit = Math.max(maxCommit, node.commitIndex());
        }
        return maxCommit;
    }

    public boolean allNodesHaveIdenticalAppliedLogs() {
        List<LogEntry> reference = null;
        for (String id : nodeIds) {
            List<LogEntry> applied = appliedByNode.get(id);
            if (reference == null) {
                reference = applied;
            } else if (!reference.equals(applied)) {
                return false;
            }
        }
        return reference != null && !reference.isEmpty();
    }

    @Override
    public void close() throws IOException {
        IOException firstError = null;
        for (String id : nodeIds) {
            RaftNode node = nodes.get(id);
            if (node != null) {
                try {
                    node.close();
                } catch (IOException e) {
                    if (firstError == null) {
                        firstError = e;
                    } else {
                        firstError.addSuppressed(e);
                    }
                }
                nodes.put(id, null);
            }
        }
        if (firstError != null) {
            throw firstError;
        }
    }

    private RaftNode startNode(String nodeId) throws IOException {
        Path nodeDir = baseDir.resolve(nodeId);
        WriteAheadLog wal = SegmentedWal.open(nodeDir.resolve("wal"), CHAOS_MAX_SEGMENT_BYTES, false);
        RaftStateStore stateStore = FileRaftStateStore.open(nodeDir.resolve("raft-state.bin"));
        List<String> peers = nodeIds.stream().filter(id -> !id.equals(nodeId)).toList();
        RaftConfig raftConfig = new RaftConfig(
                nodeId,
                peers,
                Duration.ofMillis(150),
                Duration.ofMillis(300),
                Duration.ofMillis(50));

        List<LogEntry> nodeApplied = new ArrayList<>();
        appliedByNode.put(nodeId, nodeApplied);

        return new RaftNode(
                raftConfig,
                wal,
                stateStore,
                createTransportFor(nodeId),
                entry -> onStateMachineApply(nodeApplied, entry));
    }

    private void restartNode(String nodeId) throws IOException {
        RaftNode existing = nodes.get(nodeId);
        if (existing != null) {
            existing.close();
            nodes.put(nodeId, null);
        }
        nodes.put(nodeId, startNode(nodeId));
    }

    private void onStateMachineApply(List<LogEntry> nodeApplied, LogEntry entry) {
        byte[] expected = globalAppliedByIndex.get(entry.index());
        if (expected == null) {
            globalAppliedByIndex.put(entry.index(), entry.payload());
        } else if (!Arrays.equals(expected, entry.payload())) {
            stateMachineSafetyViolations++;
        }
        nodeApplied.add(entry);
    }

    private void checkSafetyInvariants() throws IOException {
        List<RaftNode> live = liveNodes();

        // 1. Election Safety: at most one leader per term across entire simulation history
        for (RaftNode node : live) {
            if (node.role() == RaftRole.LEADER) {
                String recordedLeader = leaderByTerm.putIfAbsent(node.currentTerm(), node.nodeId());
                if (recordedLeader != null && !recordedLeader.equals(node.nodeId())) {
                    electionSafetyViolations++;
                }
            }
        }

        // 2. Log Matching & Commit Safety: committed entries at the same index must match in both term and payload
        logMatchingViolations += countCommittedLogMatchingViolations(live);
    }

    static int countCommittedLogMatchingViolations(List<RaftNode> live) throws IOException {
        int violations = 0;
        for (int i = 0; i < live.size(); i++) {
            RaftNode a = live.get(i);
            for (int j = i + 1; j < live.size(); j++) {
                RaftNode b = live.get(j);
                long sharedCommit = Math.min(a.commitIndex(), b.commitIndex());
                for (long idx = 1; idx <= sharedCommit; idx++) {
                    Optional<LogEntry> ea = a.readCommitted(idx);
                    Optional<LogEntry> eb = b.readCommitted(idx);
                    if (ea.isPresent() && eb.isPresent()
                            && !committedEntriesMatch(ea.get(), eb.get())) {
                        violations++;
                    }
                }
            }
        }
        return violations;
    }

    static boolean committedEntriesMatch(LogEntry a, LogEntry b) {
        return a.term() == b.term() && Arrays.equals(a.payload(), b.payload());
    }

    private RaftTransport createTransportFor(String senderId) {
        return new RaftTransport() {
            @Override
            public CompletableFuture<RequestVoteResponse> sendRequestVote(
                    String peerId, RequestVoteRequest request) {
                if (shouldDrop(senderId, peerId)) {
                    return CompletableFuture.failedFuture(new IOException("Chaos dropped RequestVote"));
                }
                CompletableFuture<RequestVoteResponse> future = new CompletableFuture<>();
                enqueueDelivery(() -> deliverRequestVote(senderId, peerId, request, future));
                if (shouldDuplicate()) {
                    enqueueDelivery(() -> deliverRequestVote(senderId, peerId, request, new CompletableFuture<>()));
                }
                return future;
            }

            @Override
            public CompletableFuture<AppendEntriesResponse> sendAppendEntries(
                    String peerId, AppendEntriesRequest request) {
                if (shouldDrop(senderId, peerId)) {
                    return CompletableFuture.failedFuture(new IOException("Chaos dropped AppendEntries"));
                }
                CompletableFuture<AppendEntriesResponse> future = new CompletableFuture<>();
                enqueueDelivery(() -> deliverAppendEntries(senderId, peerId, request, future));
                if (shouldDuplicate()) {
                    enqueueDelivery(() -> deliverAppendEntries(senderId, peerId, request, new CompletableFuture<>()));
                }
                return future;
            }

            @Override
            public CompletableFuture<InstallSnapshotResponse> sendInstallSnapshot(
                    String peerId, InstallSnapshotRequest request) {
                if (shouldDrop(senderId, peerId)) {
                    return CompletableFuture.failedFuture(new IOException("Chaos dropped InstallSnapshot"));
                }
                CompletableFuture<InstallSnapshotResponse> future = new CompletableFuture<>();
                enqueueDelivery(() -> deliverInstallSnapshot(senderId, peerId, request, future));
                return future;
            }

            @Override
            public void close() {
            }
        };
    }

    private void deliverRequestVote(
            String senderId,
            String peerId,
            RequestVoteRequest request,
            CompletableFuture<RequestVoteResponse> future) {
        RaftNode target = nodes.get(peerId);
        if (target == null || isPartitioned(senderId, peerId)) {
            future.completeExceptionally(new IOException("Peer unreachable: " + peerId));
            return;
        }
        try {
            future.complete(target.handleRequestVote(request));
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
        }
    }

    private void deliverAppendEntries(
            String senderId,
            String peerId,
            AppendEntriesRequest request,
            CompletableFuture<AppendEntriesResponse> future) {
        RaftNode target = nodes.get(peerId);
        if (target == null || isPartitioned(senderId, peerId)) {
            future.completeExceptionally(new IOException("Peer unreachable: " + peerId));
            return;
        }
        try {
            future.complete(target.handleAppendEntries(request));
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
        }
    }

    private void deliverInstallSnapshot(
            String senderId,
            String peerId,
            InstallSnapshotRequest request,
            CompletableFuture<InstallSnapshotResponse> future) {
        RaftNode target = nodes.get(peerId);
        if (target == null || isPartitioned(senderId, peerId)) {
            future.completeExceptionally(new IOException("Peer unreachable: " + peerId));
            return;
        }
        try {
            future.complete(target.handleInstallSnapshot(request));
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
        }
    }

    private boolean shouldDrop(String senderId, String peerId) {
        if (faultsHealed) {
            return false;
        }
        return isPartitioned(senderId, peerId) || rng.nextDouble() < config.dropRate();
    }

    private boolean shouldDuplicate() {
        return !faultsHealed && rng.nextDouble() < config.duplicateOrReorderRate();
    }

    private boolean isPartitioned(String a, String b) {
        return isolatedNodes.contains(a) || isolatedNodes.contains(b);
    }

    private void enqueueDelivery(Runnable task) {
        pendingDeliveries.add(task);
    }

    private void deliverQueuedMessages(int maxDeliveries) {
        int delivered = 0;
        while (!pendingDeliveries.isEmpty() && delivered < maxDeliveries) {
            int idx = (!faultsHealed && pendingDeliveries.size() > 1
                    && rng.nextDouble() < config.duplicateOrReorderRate())
                    ? rng.nextInt(pendingDeliveries.size())
                    : 0;
            Runnable next = pendingDeliveries.remove(idx);
            next.run();
            delivered++;
        }
    }

    private void deliverAllQueuedMessages() {
        while (!pendingDeliveries.isEmpty()) {
            pendingDeliveries.removeFirst().run();
        }
    }

    private List<RaftNode> liveNodes() {
        List<RaftNode> live = new ArrayList<>(nodeIds.size());
        for (String id : nodeIds) {
            RaftNode node = nodes.get(id);
            if (node != null) {
                live.add(node);
            }
        }
        return live;
    }

    private RaftNode pickRandomLiveNode() {
        List<RaftNode> live = liveNodes();
        if (live.isEmpty()) {
            return null;
        }
        return live.get(rng.nextInt(live.size()));
    }

    private RaftNode pickRandomLiveLeader() {
        List<RaftNode> leaders = new ArrayList<>();
        for (RaftNode node : liveNodes()) {
            if (node.role() == RaftRole.LEADER) {
                leaders.add(node);
            }
        }
        if (leaders.isEmpty()) {
            return null;
        }
        return leaders.get(rng.nextInt(leaders.size()));
    }

    private RaftNode selectMostUpToDateNode() {
        RaftNode best = null;
        for (RaftNode node : liveNodes()) {
            if (best == null
                    || node.lastLogTerm() > best.lastLogTerm()
                    || (node.lastLogTerm() == best.lastLogTerm()
                            && node.lastLogIndex() > best.lastLogIndex())
                    || (node.lastLogTerm() == best.lastLogTerm()
                            && node.lastLogIndex() == best.lastLogIndex()
                            && node.currentTerm() > best.currentTerm())) {
                best = node;
            }
        }
        if (best == null) {
            throw new IllegalStateException("No live nodes available for election");
        }
        return best;
    }

    private RaftNode findSingleLeader() {
        for (RaftNode node : liveNodes()) {
            if (node.role() == RaftRole.LEADER) {
                return node;
            }
        }
        throw new IllegalStateException("Expected an active leader after election");
    }

    private boolean allNodesConverged() {
        long targetCommit = committedCount();
        if (targetCommit == 0) {
            return false;
        }
        for (RaftNode node : liveNodes()) {
            if (node.commitIndex() != targetCommit || node.lastApplied() != targetCommit) {
                return false;
            }
        }
        return allNodesHaveIdenticalAppliedLogs();
    }
}
