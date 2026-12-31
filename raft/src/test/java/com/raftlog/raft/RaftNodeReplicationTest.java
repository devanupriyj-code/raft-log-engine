package com.raftlog.raft;

import com.raftlog.raft.RaftNodeElectionTest.InMemoryNetwork;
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
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Deterministic unit tests for Raft log replication, conflict truncation, commit rules,
 * state machine application, and partition healing (Raft §5.3, §5.4.2).
 */
class RaftNodeReplicationTest {

    @TempDir
    Path tempDir;

    @Test
    void replicatesEntriesToQuorumAdvancesCommitIndexAndAppliesToStateMachine() throws Exception {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");
        List<LogEntry> appliedN1 = new ArrayList<>();
        List<LogEntry> appliedN2 = new ArrayList<>();
        List<LogEntry> appliedN3 = new ArrayList<>();

        try (RaftNode n1 = createNode("n1", nodes, net, appliedN1);
             RaftNode n2 = createNode("n2", nodes, net, appliedN2);
             RaftNode n3 = createNode("n3", nodes, net, appliedN3)) {

            n1.startElection();
            assertThat(n1.role()).isEqualTo(RaftRole.LEADER);

            CompletableFuture<Long> f1 = n1.propose(bytes("cmd-1"));
            CompletableFuture<Long> f2 = n1.propose(bytes("cmd-2"));
            n1.sendHeartbeats(); // replicate entries
            n1.sendHeartbeats(); // propagate updated leaderCommit to followers

            long idx1 = f1.get();
            long idx2 = f2.get();
            assertThat(idx2).isGreaterThan(idx1);
            assertThat(n1.commitIndex()).isGreaterThanOrEqualTo(idx2);
            assertThat(n2.commitIndex()).isEqualTo(n1.commitIndex());
            assertThat(n3.commitIndex()).isEqualTo(n1.commitIndex());

            // All state machines applied the exact same entries in strict index order
            assertThat(appliedN1).containsAll(List.of(
                    new LogEntry(1L, idx1, bytes("cmd-1")),
                    new LogEntry(1L, idx2, bytes("cmd-2"))));
            assertThat(appliedN2).isEqualTo(appliedN1);
            assertThat(appliedN3).isEqualTo(appliedN1);
        }
    }

    @Test
    void followerRejectsProposeWithNotLeaderExceptionAndLeaderHint() throws IOException {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        try (RaftNode n1 = createNode("n1", nodes, net, new ArrayList<>());
             RaftNode n2 = createNode("n2", nodes, net, new ArrayList<>());
             RaftNode n3 = createNode("n3", nodes, net, new ArrayList<>())) {

            n1.startElection();
            n1.sendHeartbeats();
            assertThat(n3.leaderId()).contains("n1");

            CompletableFuture<Long> rejected = n2.propose(bytes("from-client"));
            assertThatThrownBy(rejected::get)
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(NotLeaderException.class)
                    .cause()
                    .satisfies(e -> assertThat(((NotLeaderException) e).leaderHint()).contains("n1"));
        }
    }

    @Test
    void followerTruncatesConflictingUncommittedSuffixOnLeaderReconciliation() throws IOException {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        // Follower has [1:t1, 2:t1, 3:t2(stale), 4:t2(stale)]
        WriteAheadLog followerWal = SegmentedWal.open(tempDir.resolve("n2-wal"));
        followerWal.append(new LogEntry(1L, 1L, bytes("shared-1")));
        followerWal.append(new LogEntry(1L, 2L, bytes("shared-2")));
        followerWal.append(new LogEntry(2L, 3L, bytes("diverged-old-3")));
        followerWal.append(new LogEntry(2L, 4L, bytes("diverged-old-4")));

        List<LogEntry> applied = new ArrayList<>();
        try (RaftNode follower = createNodeWithWal("n2", nodes, net, followerWal, applied)) {
            // New leader in term 3 sends entries starting at prevLogIndex=2, prevLogTerm=1
            LogEntry leader3 = new LogEntry(3L, 3L, bytes("new-leader-3"));
            LogEntry leader4 = new LogEntry(3L, 4L, bytes("new-leader-4"));
            AppendEntriesResponse resp = follower.handleAppendEntries(new AppendEntriesRequest(
                    3L, "n1", 2L, 1L, List.of(leader3, leader4), 4L));

            assertThat(resp.success()).isTrue();
            assertThat(resp.matchIndex()).isEqualTo(4L);
            assertThat(follower.commitIndex()).isEqualTo(4L);
            assertThat(follower.readCommitted(3L)).contains(leader3);
            assertThat(follower.readCommitted(4L)).contains(leader4);
            assertThat(applied).hasSize(4);
            assertThat(applied.get(2)).isEqualTo(leader3);
            assertThat(applied.get(3)).isEqualTo(leader4);
        }
    }

    @Test
    void followerRejectsAppendEntriesWhenPrevLogTermOrIndexDoesNotMatch() throws IOException {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        WriteAheadLog followerWal = SegmentedWal.open(tempDir.resolve("n2-wal"));
        followerWal.append(new LogEntry(1L, 1L, bytes("a")));

        try (RaftNode follower = createNodeWithWal("n2", nodes, net, followerWal, new ArrayList<>())) {
            // Missing prevLogIndex=5
            AppendEntriesResponse missingPrev = follower.handleAppendEntries(new AppendEntriesRequest(
                    2L, "n1", 5L, 2L, List.of(new LogEntry(2L, 6L, bytes("f"))), 0L));
            assertThat(missingPrev.success()).isFalse();

            // Mismatched prevLogTerm at index 1 (expected 2, actual 1)
            AppendEntriesResponse wrongTerm = follower.handleAppendEntries(new AppendEntriesRequest(
                    2L, "n1", 1L, 2L, List.of(new LogEntry(2L, 2L, bytes("b"))), 0L));
            assertThat(wrongTerm.success()).isFalse();

            // Stale term leader is rejected
            AppendEntriesResponse staleTerm = follower.handleAppendEntries(new AppendEntriesRequest(
                    1L, "n3", 1L, 1L, List.of(), 0L));
            assertThat(staleTerm.success()).isFalse();
            assertThat(staleTerm.term()).isEqualTo(2L);
        }
    }

    @Test
    void followerRejectsMalformedNonContiguousAppendEntriesWithoutMutatingWal() throws IOException {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        WriteAheadLog followerWal = SegmentedWal.open(tempDir.resolve("n2-malformed-wal"));
        followerWal.append(new LogEntry(1L, 1L, bytes("a")));

        try (RaftNode follower = createNodeWithWal("n2", nodes, net, followerWal, new ArrayList<>())) {
            // Wrong starting index (expected 2, got 3)
            AppendEntriesResponse badStart = follower.handleAppendEntries(new AppendEntriesRequest(
                    2L, "n1", 1L, 1L, List.of(new LogEntry(2L, 3L, bytes("c"))), 0L));
            assertThat(badStart.success()).isFalse();
            assertThat(follower.lastLogIndex()).isEqualTo(1L);

            // Gap inside batch ([2, 4] missing 3) must fail before writing entry 2
            AppendEntriesResponse gapped = follower.handleAppendEntries(new AppendEntriesRequest(
                    2L, "n1", 1L, 1L, List.of(
                            new LogEntry(2L, 2L, bytes("b")),
                            new LogEntry(2L, 4L, bytes("d"))), 0L));
            assertThat(gapped.success()).isFalse();
            assertThat(follower.lastLogIndex()).isEqualTo(1L);

            // Subsequent valid contiguous batch succeeds cleanly
            AppendEntriesResponse valid = follower.handleAppendEntries(new AppendEntriesRequest(
                    2L, "n1", 1L, 1L, List.of(
                            new LogEntry(2L, 2L, bytes("b")),
                            new LogEntry(2L, 3L, bytes("c"))), 3L));
            assertThat(valid.success()).isTrue();
            assertThat(valid.matchIndex()).isEqualTo(3L);
            assertThat(follower.commitIndex()).isEqualTo(3L);
        }
    }

    @Test
    void followerNeverTruncatesAlreadyCommittedEntriesOnConflictingRpc() throws IOException {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");
        LogEntry committed1 = new LogEntry(1L, 1L, bytes("committed-1"));
        LogEntry committed2 = new LogEntry(1L, 2L, bytes("committed-2"));

        try (RaftNode follower = createNode("n2", nodes, net, new ArrayList<>())) {
            AppendEntriesResponse initial = follower.handleAppendEntries(new AppendEntriesRequest(
                    1L, "n1", 0L, 0L, List.of(committed1, committed2), 2L));
            assertThat(initial.success()).isTrue();
            assertThat(follower.commitIndex()).isEqualTo(2L);

            // Rogue conflicting RPC attempting to overwrite already-committed index 2 must be rejected
            AppendEntriesResponse rogue = follower.handleAppendEntries(new AppendEntriesRequest(
                    3L, "n3", 1L, 1L, List.of(new LogEntry(3L, 2L, bytes("corrupted-overwrite"))), 2L));
            assertThat(rogue.success()).isFalse();
            assertThat(follower.commitIndex()).isEqualTo(2L);
            assertThat(follower.readCommitted(2L)).contains(committed2);
        }
    }

    @Test
    void delayedHeartbeatWithOlderPrevLogIndexNeverRegressesCommitIndex() throws IOException {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");
        LogEntry e1 = new LogEntry(1L, 1L, bytes("entry-1"));
        LogEntry e2 = new LogEntry(1L, 2L, bytes("entry-2"));
        LogEntry e3 = new LogEntry(1L, 3L, bytes("entry-3"));
        LogEntry e4 = new LogEntry(1L, 4L, bytes("entry-4"));

        try (RaftNode follower = createNode("n2", nodes, net, new ArrayList<>())) {
            AppendEntriesResponse initial = follower.handleAppendEntries(new AppendEntriesRequest(
                    1L, "n1", 0L, 0L, List.of(e1, e2, e3, e4), 4L));
            assertThat(initial.success()).isTrue();
            assertThat(follower.commitIndex()).isEqualTo(4L);

            // Delayed/reordered heartbeat with prevLogIndex=1 < commitIndex=4 and higher leaderCommit=10
            AppendEntriesResponse delayed = follower.handleAppendEntries(new AppendEntriesRequest(
                    1L, "n1", 1L, 1L, List.of(), 10L));
            assertThat(delayed.success()).isTrue();
            assertThat(follower.commitIndex()).isEqualTo(4L);
            assertThat(follower.readCommitted(4L)).contains(e4);

            // Committed-entry truncation guard must remain intact at index 3
            AppendEntriesResponse rogue = follower.handleAppendEntries(new AppendEntriesRequest(
                    2L, "n3", 2L, 1L, List.of(new LogEntry(2L, 3L, bytes("rogue-3"))), 4L));
            assertThat(rogue.success()).isFalse();
            assertThat(follower.commitIndex()).isEqualTo(4L);
            assertThat(follower.readCommitted(3L)).contains(e3);
        }
    }

    @Test
    void leaderDoesNotPileUpOverlappingReplicationRpcsToSlowPeer() throws IOException {
        List<CompletableFuture<AppendEntriesResponse>> pendingToN2 = new ArrayList<>();
        RaftTransport slowTransport = new RaftTransport() {
            @Override
            public CompletableFuture<RequestVoteResponse> sendRequestVote(
                    String peerId, RequestVoteRequest request) {
                return CompletableFuture.completedFuture(new RequestVoteResponse(request.term(), true));
            }

            @Override
            public CompletableFuture<AppendEntriesResponse> sendAppendEntries(
                    String peerId, AppendEntriesRequest request) {
                CompletableFuture<AppendEntriesResponse> future = new CompletableFuture<>();
                if ("n2".equals(peerId)) {
                    pendingToN2.add(future);
                } else {
                    future.complete(new AppendEntriesResponse(request.term(), true, 0L));
                }
                return future;
            }

            @Override
            public void close() {
            }
        };

        RaftConfig cfg = new RaftConfig(
                "n1", List.of("n2", "n3"),
                Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50));

        try (RaftNode leader = new RaftNode(
                cfg,
                SegmentedWal.open(tempDir.resolve("slow-n1-wal")),
                FileRaftStateStore.open(tempDir.resolve("slow-n1-state.bin")),
                slowTransport,
                entry -> {})) {
            leader.startElection();
            assertThat(leader.role()).isEqualTo(RaftRole.LEADER);

            // Repeated heartbeat ticks while n2's RPC is still in flight must not pile up duplicates
            for (int i = 0; i < 5; i++) {
                leader.sendHeartbeats();
            }
            assertThat(pendingToN2).hasSize(1);

            // Once n2 responds, the next heartbeat dispatches a fresh RPC
            pendingToN2.getFirst().complete(new AppendEntriesResponse(1L, true, 0L));
            leader.sendHeartbeats();
            assertThat(pendingToN2).hasSize(2);
        }
    }

    @Test
    void partitionedOldLeaderCannotCommitAndCatchesUpAfterPartitionHeals() throws Exception {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");
        List<LogEntry> appliedN1 = new ArrayList<>();
        List<LogEntry> appliedN2 = new ArrayList<>();
        List<LogEntry> appliedN3 = new ArrayList<>();

        try (RaftNode n1 = createNode("n1", nodes, net, appliedN1);
             RaftNode n2 = createNode("n2", nodes, net, appliedN2);
             RaftNode n3 = createNode("n3", nodes, net, appliedN3)) {

            // Term 1: n1 becomes leader and commits one entry across all 3 nodes
            n1.startElection();
            CompletableFuture<Long> initial = n1.propose(bytes("initial"));
            n1.sendHeartbeats();
            n1.sendHeartbeats();
            long committedIdx = initial.get();
            assertThat(n2.commitIndex()).isEqualTo(committedIdx);

            // Isolate n1 from majority {n2, n3}
            net.isolate("n1");

            // Stale leader n1 accepts a client write locally, but cannot reach quorum
            CompletableFuture<Long> uncommitted = n1.propose(bytes("stale-partition-write"));
            n1.sendHeartbeats();
            assertThat(uncommitted.isDone()).isFalse();
            assertThat(n1.commitIndex()).isEqualTo(committedIdx);

            // Majority {n2, n3} elects n2 in term 2 and commits a new entry
            n2.startElection();
            assertThat(n2.role()).isEqualTo(RaftRole.LEADER);
            assertThat(n2.currentTerm()).isEqualTo(2L);

            CompletableFuture<Long> majorityWrite = n2.propose(bytes("majority-write"));
            n2.sendHeartbeats();
            n2.sendHeartbeats();
            long newCommittedIdx = majorityWrite.get();
            assertThat(n2.commitIndex()).isGreaterThanOrEqualTo(newCommittedIdx);
            assertThat(n3.commitIndex()).isEqualTo(n2.commitIndex());

            // Heal partition: n2 replicates to n1, forcing n1 to step down, truncate stale entry, and catch up
            net.heal("n1");
            for (int round = 0; round < 5; round++) {
                n2.sendHeartbeats();
            }

            assertThat(n1.role()).isEqualTo(RaftRole.FOLLOWER);
            assertThat(n1.currentTerm()).isEqualTo(2L);
            assertThat(n1.commitIndex()).isEqualTo(n2.commitIndex());
            assertThat(appliedN1).isEqualTo(appliedN2);
            assertThat(appliedN1).isEqualTo(appliedN3);
        }
    }

    @Test
    void leaderDoesNotDirectlyCommitPriorTermEntriesUntilCurrentTermEntryReachesQuorum() throws IOException {
        // Raft §5.4.2 safety check:
        // n1 (term 3 leader) starts with an uncommitted entry at index 1 from term 1.
        // Even if replicated to n2 (majority 2/3), commitIndex must NOT advance until a term-3 entry is replicated.
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        WriteAheadLog wal1 = SegmentedWal.open(tempDir.resolve("n1-wal"));
        wal1.append(new LogEntry(1L, 1L, bytes("old-term-1")));
        WriteAheadLog wal2 = SegmentedWal.open(tempDir.resolve("n2-wal"));
        WriteAheadLog wal3 = SegmentedWal.open(tempDir.resolve("n3-wal"));

        try (RaftNode n1 = createNodeWithWal("n1", nodes, net, wal1, new ArrayList<>());
             RaftNode n2 = createNodeWithWal("n2", nodes, net, wal2, new ArrayList<>());
             RaftNode n3 = createNodeWithWal("n3", nodes, net, wal3, new ArrayList<>())) {

            // Partition n3 so only {n1, n2} communicate
            net.isolate("n3");

            // n1 wins election in term 1+ (or term 2) without proposing a new entry yet
            // Advance state so n1's election term > 1
            n1.handleRequestVote(new RequestVoteRequest(1L, "n3", 0L, 0L));
            n1.startElection(); // elects in term 2
            assertThat(n1.role()).isEqualTo(RaftRole.LEADER);
            assertThat(n1.currentTerm()).isEqualTo(2L);

            // Replicate existing term-1 entry (index 1) to n2 without committing a term-2 entry
            n1.sendHeartbeats();

            // Once a term-2 entry (leader no-op or client proposal) is replicated to {n1, n2},
            // both index 1 and the term-2 entry commit safely.
            CompletableFuture<Long> term2Future = n1.propose(bytes("term-2-entry"));
            n1.sendHeartbeats();
            assertThat(term2Future.isDone()).isTrue();
            assertThat(n1.commitIndex()).isGreaterThanOrEqualTo(2L);
            assertThat(n1.readCommitted(1L)).contains(new LogEntry(1L, 1L, bytes("old-term-1")));
            assertThat(n2.currentTerm()).isEqualTo(2L);
            assertThat(n3.currentTerm()).isZero();
        }
    }

    @Test
    void leaderCapsAppendEntriesByCountAndBytesAndCatchesUpLaggingFollowerAcrossMultipleRpcs()
            throws Exception {
        assertThatThrownBy(() -> new RaftConfig(
                "n1", List.of("n2"), Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50), 0, 1024))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RaftConfig(
                "n1", List.of("n2"), Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50), 10, 0))
                .isInstanceOf(IllegalArgumentException.class);

        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");
        List<LogEntry> appliedN1 = new ArrayList<>();
        List<LogEntry> appliedN2 = new ArrayList<>();
        List<LogEntry> appliedN3 = new ArrayList<>();
        List<AppendEntriesRequest> sentToN3 = new ArrayList<>();

        // Wrap n1's transport to inspect every AppendEntries sent to n3
        RaftTransport baseN1Transport = net.transportFor("n1");
        RaftTransport spyingN1Transport = new RaftTransport() {
            @Override
            public CompletableFuture<RequestVoteResponse> sendRequestVote(
                    String peerId, RequestVoteRequest request) {
                return baseN1Transport.sendRequestVote(peerId, request);
            }

            @Override
            public CompletableFuture<AppendEntriesResponse> sendAppendEntries(
                    String peerId, AppendEntriesRequest request) {
                if ("n3".equals(peerId) && !request.entries().isEmpty()) {
                    sentToN3.add(request);
                }
                return baseN1Transport.sendAppendEntries(peerId, request);
            }

            @Override
            public void close() {
            }
        };

        // Cap each AppendEntries RPC at max 2 entries and max 70 payload bytes
        RaftConfig leaderCfg = new RaftConfig(
                "n1", List.of("n2", "n3"),
                Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50),
                2, 70);

        try (RaftNode n1 = new RaftNode(
                leaderCfg,
                SegmentedWal.open(tempDir.resolve("cap-n1-wal")),
                FileRaftStateStore.open(tempDir.resolve("cap-n1-state.bin")),
                spyingN1Transport,
                appliedN1::add);
             RaftNode n2 = createNode("n2", nodes, net, appliedN2);
             RaftNode n3 = createNode("n3", nodes, net, appliedN3)) {

            net.register("n1", n1);

            // Isolate n3 so it falls behind by 7 entries (including a 120-byte oversized single entry)
            net.isolate("n3");
            n1.startElection();

            List<CompletableFuture<Long>> proposals = new ArrayList<>();
            for (int i = 1; i <= 4; i++) {
                proposals.add(n1.propose(new byte[25])); // 25B each: 2 fit within 70B cap
            }
            proposals.add(n1.propose(new byte[120]));     // single oversized entry (> 70B cap) must still ship alone
            proposals.add(n1.propose(new byte[45]));      // 45B + 45B = 90B > 70B => splits into separate RPCs
            proposals.add(n1.propose(new byte[45]));

            for (int r = 0; r < 8; r++) {
                n1.sendHeartbeats();
            }
            for (CompletableFuture<Long> f : proposals) {
                f.get();
            }
            assertThat(n1.commitIndex()).isEqualTo(8L);
            assertThat(n2.commitIndex()).isEqualTo(8L);

            // Heal n3 and verify chunked catch-up respects both count and byte caps
            net.heal("n3");
            for (int r = 0; r < 10; r++) {
                n1.sendHeartbeats();
            }

            assertThat(n3.commitIndex()).isEqualTo(8L);
            assertThat(appliedN3).isEqualTo(appliedN1);
            assertThat(sentToN3).hasSizeGreaterThanOrEqualTo(5);

            for (AppendEntriesRequest req : sentToN3) {
                assertThat(req.entries().size()).isLessThanOrEqualTo(2);
                int totalPayloadBytes = req.entries().stream().mapToInt(LogEntry::payloadLength).sum();
                if (req.entries().size() > 1) {
                    assertThat(totalPayloadBytes).isLessThanOrEqualTo(70);
                }
            }
        }
    }

    @Test
    void startedLeaderReplicatesProposeImmediatelyWithoutWaitingForHeartbeatInterval() throws Exception {
        InMemoryNetwork net = new InMemoryNetwork();
        List<LogEntry> appliedN1 = new CopyOnWriteArrayList<>();

        // Configure a very long heartbeat interval (10s) so waiting for the periodic tick would fail the 1s timeout
        RaftConfig slowHeartbeatN1 = new RaftConfig(
                "n1", List.of("n2", "n3"), Duration.ofSeconds(15), Duration.ofSeconds(30), Duration.ofSeconds(10));
        RaftConfig slowHeartbeatN2 = new RaftConfig(
                "n2", List.of("n1", "n3"), Duration.ofSeconds(15), Duration.ofSeconds(30), Duration.ofSeconds(10));
        RaftConfig slowHeartbeatN3 = new RaftConfig(
                "n3", List.of("n1", "n2"), Duration.ofSeconds(15), Duration.ofSeconds(30), Duration.ofSeconds(10));

        try (RaftNode n1 = new RaftNode(
                slowHeartbeatN1,
                SegmentedWal.open(tempDir.resolve("imm-n1-wal")),
                FileRaftStateStore.open(tempDir.resolve("imm-n1-state.bin")),
                net.transportFor("n1"),
                appliedN1::add);
             RaftNode n2 = new RaftNode(
                     slowHeartbeatN2,
                     SegmentedWal.open(tempDir.resolve("imm-n2-wal")),
                     FileRaftStateStore.open(tempDir.resolve("imm-n2-state.bin")),
                     net.transportFor("n2"),
                     entry -> {});
             RaftNode n3 = new RaftNode(
                     slowHeartbeatN3,
                     SegmentedWal.open(tempDir.resolve("imm-n3-wal")),
                     FileRaftStateStore.open(tempDir.resolve("imm-n3-state.bin")),
                     net.transportFor("n3"),
                     entry -> {})) {

            net.register("n1", n1);
            net.register("n2", n2);
            net.register("n3", n3);

            n1.startElection();
            assertThat(n1.role()).isEqualTo(RaftRole.LEADER);
            // Send initial empty heartbeat to establish nextHeartbeatNanos 10s in the future
            n1.sendHeartbeats();

            n1.start();
            n2.start();
            n3.start();

            CompletableFuture<Long> proposal = n1.propose(bytes("immediate-replication"));
            long committedIndex = proposal.get(1, TimeUnit.SECONDS);

            assertThat(committedIndex).isEqualTo(2L);
            assertThat(n1.commitIndex()).isEqualTo(2L);
            assertThat(n2.lastLogIndex()).isEqualTo(2L);
            assertThat(n3.lastLogIndex()).isEqualTo(2L);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            while (n1.lastApplied() < 2L && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertThat(n1.lastApplied()).isEqualTo(2L);
            assertThat(appliedN1).containsExactly(
                    new LogEntry(1L, 1L, new byte[0]),
                    new LogEntry(1L, 2L, bytes("immediate-replication")));
        }
    }

    @Test
    void slowStateMachineApplyRunsOnDedicatedWorkerWithoutBlockingIncomingRpcs() throws Exception {
        InMemoryNetwork net = new InMemoryNetwork();
        CountDownLatch applyStarted = new CountDownLatch(1);
        CountDownLatch releaseApply = new CountDownLatch(1);
        List<LogEntry> appliedFollower = new CopyOnWriteArrayList<>();

        StateMachine slowStateMachine = entry -> {
            if (entry.index() == 1L) {
                applyStarted.countDown();
                try {
                    releaseApply.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            appliedFollower.add(entry);
        };

        RaftConfig followerCfg = new RaftConfig(
                "n2", List.of("n1", "n3"),
                Duration.ofSeconds(15), Duration.ofSeconds(30), Duration.ofSeconds(10));

        try (RaftNode follower = new RaftNode(
                followerCfg,
                SegmentedWal.open(tempDir.resolve("slow-sm-n2-wal")),
                FileRaftStateStore.open(tempDir.resolve("slow-sm-n2-state.bin")),
                net.transportFor("n2"),
                slowStateMachine)) {

            follower.start();

            // Commit entry #1 on follower -> dedicated applier worker enters slowStateMachine.apply()
            LogEntry e1 = new LogEntry(1L, 1L, bytes("slow-entry-1"));
            AppendEntriesResponse r1 = follower.handleAppendEntries(
                    new AppendEntriesRequest(1L, "n1", 0L, 0L, List.of(e1), 1L));
            assertThat(r1.success()).isTrue();
            assertThat(applyStarted.await(2, TimeUnit.SECONDS)).isTrue();

            // While stateMachine.apply() is blocked on entry #1, RaftNode.lock must remain free for RPCs!
            LogEntry e2 = new LogEntry(1L, 2L, bytes("while-apply-blocked-2"));
            AppendEntriesResponse heartbeatResp = follower.handleAppendEntries(
                    new AppendEntriesRequest(1L, "n1", 1L, 1L, List.of(e2), 2L));
            assertThat(heartbeatResp.success()).isTrue();
            assertThat(heartbeatResp.matchIndex()).isEqualTo(2L);
            assertThat(follower.commitIndex()).isEqualTo(2L);
            assertThat(follower.lastApplied()).isZero();

            // Unblock entry #1 and verify strict sequential application of [1, 2]
            releaseApply.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (follower.lastApplied() < 2L && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertThat(follower.lastApplied()).isEqualTo(2L);
            assertThat(appliedFollower).containsExactly(e1, e2);
        }
    }

    @Test
    void leaderFastBacktracksLongDivergedFollowerSuffixInConstantRoundTrips() throws Exception {
        // Shared prefix: index 1 (term 1), indices 2..4 (term 2)
        // Leader (term 5) has: [1:t1, 2..4:t2, 5..30:t5]
        // Follower has diverged suffix: [1:t1, 2..4:t2, 5..25:t2, 26..45:t3] (41 conflicting entries across 2 terms!)
        // Without conflictTerm/conflictIndex, backtracking takes 26+ RPCs; with fast rollback, <= 3 RPCs!
        WriteAheadLog leaderWal = SegmentedWal.open(tempDir.resolve("fast-leader-wal"));
        WriteAheadLog followerWal = SegmentedWal.open(tempDir.resolve("fast-follower-wal"));
        WriteAheadLog peer3Wal = SegmentedWal.open(tempDir.resolve("fast-peer3-wal"));

        LogEntry shared1 = new LogEntry(1L, 1L, bytes("shared-1"));
        leaderWal.append(shared1);
        followerWal.append(shared1);
        peer3Wal.append(shared1);
        for (int i = 2; i <= 4; i++) {
            LogEntry shared = new LogEntry(2L, i, bytes("shared-" + i));
            leaderWal.append(shared);
            followerWal.append(shared);
            peer3Wal.append(shared);
        }
        for (int i = 5; i <= 30; i++) {
            LogEntry leaderEntry = new LogEntry(5L, i, bytes("leader-" + i));
            leaderWal.append(leaderEntry);
            peer3Wal.append(leaderEntry);
        }
        for (int i = 5; i <= 25; i++) {
            followerWal.append(new LogEntry(2L, i, bytes("stale-t2-" + i)));
        }
        for (int i = 26; i <= 45; i++) {
            followerWal.append(new LogEntry(3L, i, bytes("stale-t3-" + i)));
        }

        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");
        List<AppendEntriesRequest> rpcsToFollower = new ArrayList<>();

        RaftTransport baseN1 = net.transportFor("n1");
        RaftTransport countingN1 = new RaftTransport() {
            @Override
            public CompletableFuture<RequestVoteResponse> sendRequestVote(String peerId, RequestVoteRequest req) {
                return baseN1.sendRequestVote(peerId, req);
            }

            @Override
            public CompletableFuture<AppendEntriesResponse> sendAppendEntries(String peerId, AppendEntriesRequest req) {
                if ("n2".equals(peerId)) {
                    rpcsToFollower.add(req);
                }
                return baseN1.sendAppendEntries(peerId, req);
            }

            @Override
            public void close() {
            }
        };

        RaftStateStore leaderState = FileRaftStateStore.open(tempDir.resolve("fast-n1-state.bin"));
        leaderState.save(new RaftState(5L, java.util.Optional.of("n1")));
        RaftConfig leaderCfg = new RaftConfig(
                "n1", List.of("n2", "n3"),
                Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50));

        try (RaftNode leader = new RaftNode(leaderCfg, leaderWal, leaderState, countingN1, entry -> {});
             RaftNode follower = createNodeWithWal("n2", nodes, net, followerWal, new ArrayList<>());
             RaftNode peer3 = createNodeWithWal("n3", nodes, net, peer3Wal, new ArrayList<>())) {

            net.register("n1", leader);
            leader.startElection(); // elects in term 6
            assertThat(leader.role()).isEqualTo(RaftRole.LEADER);

            // Round 1: prevLogIndex=30 (term 5 vs follower's term 3) -> jumps past term 3 to index 26
            // Round 2: prevLogIndex=25 (term 5 vs follower's term 2) -> leader has term 2 up to index 4 -> jumps to index 5!
            // Round 3: prevLogIndex=4 (term 2 matches!) -> truncates 5..45 and appends 5..30!
            leader.sendHeartbeats();
            leader.sendHeartbeats();
            leader.sendHeartbeats();

            assertThat(rpcsToFollower).hasSize(3);
            assertThat(follower.lastLogIndex()).isEqualTo(31L);
            assertThat(follower.lastLogTerm()).isEqualTo(6L);
            assertThat(peer3.lastLogIndex()).isEqualTo(31L);
        }
    }

    @Test
    void newlyElectedLeaderCommitsPriorTermEntriesViaZeroByteNoOpWithoutClientWrite() throws IOException {
        // Verify BOTH Raft §5.4.2 safety and commit liveness:
        // n1 starts with uncommitted term-1 entry at index 1 and elects in term 2 (appending 0-byte no-op at index 2).
        // With maxAppendEntriesCount=1, RPC #1 replicates ONLY index 1 (term 1) -> commitIndex must stay 0!
        // RPC #2 replicates index 2 (term 2 no-op) -> BOTH index 1 and index 2 commit without any client propose()!
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        WriteAheadLog wal1 = SegmentedWal.open(tempDir.resolve("noop-n1-wal"));
        wal1.append(new LogEntry(1L, 1L, bytes("prior-term-entry")));
        RaftStateStore state1 = FileRaftStateStore.open(tempDir.resolve("noop-n1-state.bin"));
        state1.save(new RaftState(1L, java.util.Optional.empty()));

        RaftConfig singleEntryBatchCfg = new RaftConfig(
                "n1", List.of("n2", "n3"),
                Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50),
                1, 1024);

        try (RaftNode n1 = new RaftNode(singleEntryBatchCfg, wal1, state1, net.transportFor("n1"), entry -> {});
             RaftNode n2 = createNode("n2", nodes, net, new ArrayList<>());
             RaftNode n3 = createNode("n3", nodes, net, new ArrayList<>())) {

            net.register("n1", n1);
            net.isolate("n3");

            n1.startElection(); // elects in term 2, appends 0-byte no-op at index 2
            assertThat(n1.role()).isEqualTo(RaftRole.LEADER);
            assertThat(n1.currentTerm()).isEqualTo(2L);
            assertThat(n1.lastLogIndex()).isEqualTo(2L);

            // Round 1: n2 starts at nextIndex=2 (prevLogIndex=1 missing on n2 -> backtracks to 1)
            n1.sendHeartbeats();
            assertThat(n1.commitIndex()).isZero();

            // Round 2: ships ONLY index 1 (term 1) because maxAppendEntriesCount=1 -> §5.4.2 forbids committing term-1 entry!
            n1.sendHeartbeats();
            assertThat(n2.lastLogIndex()).isEqualTo(1L);
            assertThat(n1.commitIndex()).isZero();

            // Round 3: ships index 2 (term-2 0-byte no-op) -> commits BOTH index 1 and index 2 with zero client writes!
            n1.sendHeartbeats();
            assertThat(n1.commitIndex()).isEqualTo(2L);
            assertThat(n1.readCommitted(1L)).contains(new LogEntry(1L, 1L, bytes("prior-term-entry")));
            assertThat(n1.readCommitted(2L)).contains(new LogEntry(2L, 2L, new byte[0]));
            assertThat(n3.currentTerm()).isZero();
        }
    }

    @Test
    void readIndexConfirmsQuorumOnHealthyLeaderAndRejectsPartitionedOrSteppedDownLeader() throws Exception {
        InMemoryNetwork net = new InMemoryNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        try (RaftNode n1 = createNode("n1", nodes, net, new ArrayList<>());
             RaftNode n2 = createNode("n2", nodes, net, new ArrayList<>());
             RaftNode n3 = createNode("n3", nodes, net, new ArrayList<>())) {

            n1.startElection(); // term 1
            CompletableFuture<Long> write1 = n1.propose(bytes("val-1"));
            n1.sendHeartbeats();
            n1.sendHeartbeats();
            long idx1 = write1.get();

            // Healthy leader confirms ReadIndex; follower rejects with NotLeaderException("n1")
            assertThat(n1.readIndex().get()).isEqualTo(idx1);
            assertThat(n1.readCommittedLinearizable(idx1).get())
                    .map(LogEntry::payload).contains(bytes("val-1"));
            assertThatThrownBy(() -> n2.readIndex().get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(NotLeaderException.class)
                    .cause()
                    .satisfies(e -> assertThat(((NotLeaderException) e).leaderHint()).contains("n1"));

            // Partition old leader n1: n1 still believes it is LEADER, but ReadIndex must fail (no quorum)
            net.isolate("n1");
            assertThat(n1.role()).isEqualTo(RaftRole.LEADER);
            assertThatThrownBy(() -> n1.readIndex().get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IOException.class);

            // Majority {n2, n3} elects n2 in term 2 and commits val-2
            n2.startElection();
            CompletableFuture<Long> write2 = n2.propose(bytes("val-2"));
            n2.sendHeartbeats();
            n2.sendHeartbeats();
            long idx2 = write2.get();
            assertThat(n2.readIndex().get()).isEqualTo(idx2);
            assertThat(n2.readCommittedLinearizable(idx2).get())
                    .map(LogEntry::payload).contains(bytes("val-2"));

            // Heal partition BEFORE n2 sends a heartbeat to n1: n1's ReadIndex discovers term 2,
            // forces immediate step-down to FOLLOWER, and rejects with NotLeaderException!
            net.heal("n1");
            assertThat(n1.role()).isEqualTo(RaftRole.LEADER);
            assertThatThrownBy(() -> n1.readIndex().get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(NotLeaderException.class);
            assertThat(n1.role()).isEqualTo(RaftRole.FOLLOWER);
            assertThat(n1.currentTerm()).isEqualTo(2L);
            assertThat(n3.currentTerm()).isEqualTo(2L);
        }
    }

    private RaftNode createNode(
            String nodeId, List<String> allNodes, InMemoryNetwork net, List<LogEntry> applied)
            throws IOException {
        WriteAheadLog wal = SegmentedWal.open(tempDir.resolve(nodeId + "-wal"));
        return createNodeWithWal(nodeId, allNodes, net, wal, applied);
    }

    private RaftNode createNodeWithWal(
            String nodeId,
            List<String> allNodes,
            InMemoryNetwork net,
            WriteAheadLog wal,
            List<LogEntry> applied) throws IOException {
        RaftStateStore stateStore = FileRaftStateStore.open(tempDir.resolve(nodeId + "-state.bin"));
        List<String> peers = allNodes.stream().filter(id -> !id.equals(nodeId)).toList();
        RaftConfig config = new RaftConfig(
                nodeId,
                peers,
                Duration.ofMillis(150),
                Duration.ofMillis(300),
                Duration.ofMillis(50));
        RaftNode node = new RaftNode(config, wal, stateStore, net.transportFor(nodeId), applied::add);
        net.register(nodeId, node);
        return node;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
