package com.raftlog.raft;

import com.raftlog.storage.LogEntry;
import com.raftlog.storage.SegmentedWal;
import com.raftlog.storage.WriteAheadLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Deterministic unit tests for Raft leader election safety and vote-granting rules (Raft §5.2, §5.4.1).
 */
class RaftNodeElectionTest {

    @TempDir
    Path tempDir;

    @Test
    void startsAsFollowerInTermZeroAndElectsLeaderWithMajorityQuorum() throws IOException {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        try (RaftNode n1 = createNode("n1", nodes, net);
             RaftNode n2 = createNode("n2", nodes, net);
             RaftNode n3 = createNode("n3", nodes, net)) {

            assertThat(n1.role()).isEqualTo(RaftRole.FOLLOWER);
            assertThat(n1.currentTerm()).isZero();
            assertThat(n1.votedFor()).isEmpty();

            n1.startElection();

            assertThat(n1.role()).isEqualTo(RaftRole.LEADER);
            assertThat(n1.currentTerm()).isEqualTo(1L);
            assertThat(n1.votedFor()).contains("n1");
            assertThat(n2.role()).isEqualTo(RaftRole.FOLLOWER);
            assertThat(n2.currentTerm()).isEqualTo(1L);
            assertThat(n2.votedFor()).contains("n1");
            assertThat(n3.role()).isEqualTo(RaftRole.FOLLOWER);
            assertThat(n3.currentTerm()).isEqualTo(1L);
        }
    }

    @Test
    void grantsAtMostOneVotePerTermAndIsIdempotentForSameCandidate() throws IOException {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        try (RaftNode n1 = createNode("n1", nodes, net)) {
            RequestVoteResponse first = n1.handleRequestVote(new RequestVoteRequest(2L, "n2", 0L, 0L));
            assertThat(first.voteGranted()).isTrue();
            assertThat(first.term()).isEqualTo(2L);
            assertThat(n1.votedFor()).contains("n2");

            // Duplicate request from the same candidate in the same term must still succeed
            RequestVoteResponse retry = n1.handleRequestVote(new RequestVoteRequest(2L, "n2", 0L, 0L));
            assertThat(retry.voteGranted()).isTrue();

            // Different candidate in the same term must be rejected
            RequestVoteResponse rival = n1.handleRequestVote(new RequestVoteRequest(2L, "n3", 0L, 0L));
            assertThat(rival.voteGranted()).isFalse();
            assertThat(n1.votedFor()).contains("n2");

            // Stale term request must be rejected
            RequestVoteResponse stale = n1.handleRequestVote(new RequestVoteRequest(1L, "n3", 10L, 1L));
            assertThat(stale.voteGranted()).isFalse();
            assertThat(stale.term()).isEqualTo(2L);
        }
    }

    @Test
    void rejectsVoteForCandidateWithLessUpToDateLog() throws IOException {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");
        WriteAheadLog wal = SegmentedWal.open(tempDir.resolve("n1-wal"));
        wal.append(entry(1L, 1L, "a"));
        wal.append(entry(2L, 2L, "b"));
        wal.append(entry(2L, 3L, "c"));

        try (RaftNode voter = createNodeWithWal("n1", nodes, net, wal)) {
            // Lower lastLogTerm (1 < 2) even with longer log (index 10 > 3) must be rejected
            RequestVoteResponse lowerTerm = voter.handleRequestVote(
                    new RequestVoteRequest(3L, "n2", 10L, 1L));
            assertThat(lowerTerm.voteGranted()).isFalse();
            assertThat(voter.currentTerm()).isEqualTo(3L);
            assertThat(voter.votedFor()).isEmpty();

            // Same lastLogTerm (2 == 2) but shorter log (index 2 < 3) must be rejected
            RequestVoteResponse shorterLog = voter.handleRequestVote(
                    new RequestVoteRequest(3L, "n2", 2L, 2L));
            assertThat(shorterLog.voteGranted()).isFalse();

            // Same lastLogTerm (2 == 2) and equal/longer log (index 3 >= 3) must be granted
            RequestVoteResponse upToDate = voter.handleRequestVote(
                    new RequestVoteRequest(3L, "n3", 3L, 2L));
            assertThat(upToDate.voteGranted()).isTrue();
            assertThat(voter.votedFor()).contains("n3");
        }
    }

    @Test
    void candidateCannotWinElectionWithoutMajorityQuorum() throws IOException {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        try (RaftNode n1 = createNode("n1", nodes, net);
             RaftNode n2 = createNode("n2", nodes, net);
             RaftNode n3 = createNode("n3", nodes, net)) {

            // Isolate n1 from both peers
            net.isolate("n1");

            n1.startElection();

            assertThat(n1.role()).isEqualTo(RaftRole.CANDIDATE);
            assertThat(n1.currentTerm()).isEqualTo(1L);
            assertThat(n2.currentTerm()).isZero();
            assertThat(n3.currentTerm()).isZero();
        }
    }

    @Test
    void leaderStepsDownToFollowerUponSeeingHigherTerm() throws IOException {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        try (RaftNode n1 = createNode("n1", nodes, net);
             RaftNode n2 = createNode("n2", nodes, net);
             RaftNode n3 = createNode("n3", nodes, net)) {

            n1.startElection();
            assertThat(n1.role()).isEqualTo(RaftRole.LEADER);
            assertThat(n1.currentTerm()).isEqualTo(1L);

            // Receive AppendEntries from a new leader in term 5
            AppendEntriesResponse response = n1.handleAppendEntries(
                    new AppendEntriesRequest(5L, "n2", 0L, 0L, List.of(), 0L));

            assertThat(response.success()).isTrue();
            assertThat(n1.role()).isEqualTo(RaftRole.FOLLOWER);
            assertThat(n1.currentTerm()).isEqualTo(5L);
            assertThat(n1.leaderId()).contains("n2");
            assertThat(n1.votedFor()).isEmpty();
            assertThat(n2.role()).isEqualTo(RaftRole.FOLLOWER);
            assertThat(n3.role()).isEqualTo(RaftRole.FOLLOWER);
        }
    }

    @Test
    void persistsTermAndVoteBeforeRespondingToVoteRequest() throws IOException {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");
        Path statePath = tempDir.resolve("n1-state.bin");
        Path walDir = tempDir.resolve("n1-wal");

        try (RaftNode n1 = new RaftNode(
                config("n1", nodes),
                SegmentedWal.open(walDir),
                FileRaftStateStore.open(statePath),
                net.transportFor("n1"),
                entry -> {})) {
            RequestVoteResponse resp = n1.handleRequestVote(new RequestVoteRequest(4L, "n2", 0L, 0L));
            assertThat(resp.voteGranted()).isTrue();
        }

        // Reopen node after simulated crash; it must remember term=4 and votedFor=n2
        try (RaftNode restarted = new RaftNode(
                config("n1", nodes),
                SegmentedWal.open(walDir),
                FileRaftStateStore.open(statePath),
                net.transportFor("n1"),
                entry -> {})) {
            assertThat(restarted.currentTerm()).isEqualTo(4L);
            assertThat(restarted.votedFor()).contains("n2");

            // Must refuse to vote for n3 in term 4 after restart
            RequestVoteResponse rival = restarted.handleRequestVote(
                    new RequestVoteRequest(4L, "n3", 0L, 0L));
            assertThat(rival.voteGranted()).isFalse();
        }
    }

    @Test
    void leaderTimerRespectsConfiguredHeartbeatIntervalInsteadOfFiringEveryTick() throws Exception {
        AtomicInteger appendCount = new AtomicInteger();
        RaftTransport countingTransport = new RaftTransport() {
            @Override
            public CompletableFuture<RequestVoteResponse> sendRequestVote(
                    String peerId, RequestVoteRequest request) {
                return CompletableFuture.completedFuture(new RequestVoteResponse(request.term(), true));
            }

            @Override
            public CompletableFuture<AppendEntriesResponse> sendAppendEntries(
                    String peerId, AppendEntriesRequest request) {
                appendCount.incrementAndGet();
                return CompletableFuture.completedFuture(new AppendEntriesResponse(request.term(), true, 0L));
            }

            @Override
            public void close() {
            }
        };

        // Heartbeat interval is 120 ms (6x longer than the 20 ms timer tick).
        RaftConfig cfg = new RaftConfig(
                "n1",
                List.of("n2"),
                Duration.ofMillis(400),
                Duration.ofMillis(600),
                Duration.ofMillis(120));

        try (RaftNode leader = new RaftNode(
                cfg,
                SegmentedWal.open(tempDir.resolve("hb-wal")),
                FileRaftStateStore.open(tempDir.resolve("hb-state.bin")),
                countingTransport,
                entry -> {})) {
            leader.startElection();
            assertThat(leader.role()).isEqualTo(RaftRole.LEADER);

            leader.start();
            Thread.sleep(280);

            // Expect initial immediate heartbeat + ~2 interval heartbeats (far below ~14 if firing every 20 ms)
            assertThat(appendCount.get()).isBetween(2, 5);
        }
    }

    @Test
    void singleNodeClusterElectsImmediatelyAndCommitsOnPropose() throws Exception {
        InMemoryNetwork net = new InMemoryNetwork();
        List<LogEntry> applied = new ArrayList<>();
        RaftConfig singleNodeCfg = new RaftConfig(
                "solo", List.of(), Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50));

        try (RaftNode solo = new RaftNode(
                singleNodeCfg,
                SegmentedWal.open(tempDir.resolve("solo-wal")),
                FileRaftStateStore.open(tempDir.resolve("solo-state.bin")),
                net.transportFor("solo"),
                applied::add)) {

            solo.startElection();
            assertThat(solo.role()).isEqualTo(RaftRole.LEADER);
            assertThat(solo.currentTerm()).isEqualTo(1L);
            assertThat(solo.leaderId()).contains("solo");
            // Leader no-op entry at index 1 commits immediately on a single-node cluster
            assertThat(solo.commitIndex()).isEqualTo(1L);
            assertThat(solo.readCommitted(1L)).map(LogEntry::payloadLength).contains(0);

            CompletableFuture<Long> f1 = solo.propose("one".getBytes(StandardCharsets.UTF_8));
            CompletableFuture<Long> f2 = solo.propose("two".getBytes(StandardCharsets.UTF_8));
            assertThat(f1.isDone()).isTrue();
            assertThat(f2.isDone()).isTrue();
            assertThat(f1.get()).isEqualTo(2L);
            assertThat(f2.get()).isEqualTo(3L);
            assertThat(solo.commitIndex()).isEqualTo(3L);
            assertThat(solo.lastApplied()).isEqualTo(3L);
            assertThat(applied).hasSize(3);
            assertThat(solo.readCommitted(3L)).map(LogEntry::payload)
                    .contains("two".getBytes(StandardCharsets.UTF_8));
        }
    }

    @Test
    void splitVoteInTermOneRecoversCleanlyInSubsequentTerm() throws IOException {
        // 4-node cluster (quorum = 3): split into {n1, n3} and {n2, n4} so n1 and n2 each win 2 votes in term 1
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3", "n4");

        try (RaftNode n1 = createNode("n1", nodes, net);
             RaftNode n2 = createNode("n2", nodes, net);
             RaftNode n3 = createNode("n3", nodes, net);
             RaftNode n4 = createNode("n4", nodes, net)) {

            // Partition into two 2-node halves: {n1, n3} cannot reach {n2, n4}
            net.blockBetween("n1", "n2");
            net.blockBetween("n1", "n4");
            net.blockBetween("n3", "n2");
            net.blockBetween("n3", "n4");

            n1.startElection(); // wins self + n3 = 2/4 (< quorum 3)
            n2.startElection(); // wins self + n4 = 2/4 (< quorum 3)

            assertThat(n1.role()).isEqualTo(RaftRole.CANDIDATE);
            assertThat(n2.role()).isEqualTo(RaftRole.CANDIDATE);
            assertThat(n1.currentTerm()).isEqualTo(1L);
            assertThat(n2.currentTerm()).isEqualTo(1L);
            assertThat(n3.votedFor()).contains("n1");
            assertThat(n4.votedFor()).contains("n2");

            // Heal partition and start next-term election on n1 -> wins 4/4 quorum and steps n2 down
            net.clearLinkBlocks();
            n1.startElection();

            assertThat(n1.role()).isEqualTo(RaftRole.LEADER);
            assertThat(n1.currentTerm()).isEqualTo(2L);
            assertThat(n2.role()).isEqualTo(RaftRole.FOLLOWER);
            assertThat(n2.currentTerm()).isEqualTo(2L);
            assertThat(n3.currentTerm()).isEqualTo(2L);
            assertThat(n4.currentTerm()).isEqualTo(2L);
        }
    }

    @Test
    void raftConfigRejectsDuplicateSelfAndBlankPeerIds() {
        assertThatThrownBy(() -> new RaftConfig(
                "n1", List.of("n2", "n2", "n3"),
                Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate");

        assertThatThrownBy(() -> new RaftConfig(
                "n1", List.of("n1", "n2"),
                Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("self");

        assertThatThrownBy(() -> new RaftConfig(
                "n1", List.of("n2", "   "),
                Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private RaftNode createNode(String nodeId, List<String> allNodes, InMemoryNetwork net) throws IOException {
        WriteAheadLog wal = SegmentedWal.open(tempDir.resolve(nodeId + "-wal"));
        return createNodeWithWal(nodeId, allNodes, net, wal);
    }

    private RaftNode createNodeWithWal(
            String nodeId, List<String> allNodes, InMemoryNetwork net, WriteAheadLog wal) throws IOException {
        RaftStateStore stateStore = FileRaftStateStore.open(tempDir.resolve(nodeId + "-state.bin"));
        RaftNode node = new RaftNode(
                config(nodeId, allNodes),
                wal,
                stateStore,
                net.transportFor(nodeId),
                entry -> {});
        net.register(nodeId, node);
        return node;
    }

    private static RaftConfig config(String nodeId, List<String> allNodes) {
        List<String> peers = allNodes.stream().filter(id -> !id.equals(nodeId)).toList();
        return new RaftConfig(
                nodeId,
                peers,
                Duration.ofMillis(150),
                Duration.ofMillis(300),
                Duration.ofMillis(50));
    }

    private static LogEntry entry(long term, long index, String payload) {
        return new LogEntry(term, index, payload.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Synchronous in-memory Raft transport harness supporting partitions for deterministic tests.
     */
    static final class InMemoryNetwork {
        private final Map<String, RaftRpcHandler> handlers = new HashMap<>();
        private final Set<String> isolatedNodes = new HashSet<>();
        private final Set<String> blockedLinks = new HashSet<>();

        void register(String nodeId, RaftRpcHandler handler) {
            handlers.put(nodeId, handler);
        }

        void isolate(String nodeId) {
            isolatedNodes.add(nodeId);
        }

        void heal(String nodeId) {
            isolatedNodes.remove(nodeId);
        }

        void blockBetween(String a, String b) {
            blockedLinks.add(a + "->" + b);
            blockedLinks.add(b + "->" + a);
        }

        void clearLinkBlocks() {
            blockedLinks.clear();
        }

        private boolean isBlocked(String senderId, String peerId) {
            return isolatedNodes.contains(senderId)
                    || isolatedNodes.contains(peerId)
                    || blockedLinks.contains(senderId + "->" + peerId);
        }

        RaftTransport transportFor(String senderId) {
            return new RaftTransport() {
                @Override
                public CompletableFuture<RequestVoteResponse> sendRequestVote(
                        String peerId, RequestVoteRequest request) {
                    if (isBlocked(senderId, peerId)) {
                        return CompletableFuture.failedFuture(new IOException("Network partition"));
                    }
                    RaftRpcHandler target = handlers.get(peerId);
                    if (target == null) {
                        return CompletableFuture.failedFuture(new IOException("Unknown peer: " + peerId));
                    }
                    return CompletableFuture.completedFuture(target.handleRequestVote(request));
                }

                @Override
                public CompletableFuture<AppendEntriesResponse> sendAppendEntries(
                        String peerId, AppendEntriesRequest request) {
                    if (isBlocked(senderId, peerId)) {
                        return CompletableFuture.failedFuture(new IOException("Network partition"));
                    }
                    RaftRpcHandler target = handlers.get(peerId);
                    if (target == null) {
                        return CompletableFuture.failedFuture(new IOException("Unknown peer: " + peerId));
                    }
                    return CompletableFuture.completedFuture(target.handleAppendEntries(request));
                }

                @Override
                public void close() {
                }
            };
        }
    }
}
