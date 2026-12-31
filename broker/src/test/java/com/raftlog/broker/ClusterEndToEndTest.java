package com.raftlog.broker;

import com.raftlog.raft.AppendEntriesRequest;
import com.raftlog.raft.AppendEntriesResponse;
import com.raftlog.raft.FileRaftStateStore;
import com.raftlog.raft.PeerAddress;
import com.raftlog.raft.RaftConfig;
import com.raftlog.raft.RaftNode;
import com.raftlog.raft.RaftRole;
import com.raftlog.raft.RaftRpcHandler;
import com.raftlog.raft.RequestVoteRequest;
import com.raftlog.raft.RequestVoteResponse;
import com.raftlog.storage.LogEntry;
import com.raftlog.storage.SegmentedWal;
import com.raftlog.transport.GrpcRaftServer;
import com.raftlog.transport.GrpcRaftTransport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end integration test exercising a live 3-node cluster across all Phase 2 modules:
 * {@code storage} (WAL) + {@code raft} (consensus timers) + {@code transport} (gRPC/Protobuf)
 * + {@code broker} (client API).
 */
class ClusterEndToEndTest {

    @TempDir
    Path tempDir;

    @Test
    void electsLeaderReplicatesOverGrpcAndSurvivesLeaderFailover() throws Exception {
        List<String> nodeIds = List.of("n1", "n2", "n3");
        Map<String, AtomicReference<RaftRpcHandler>> delegates = new HashMap<>();
        Map<String, GrpcRaftServer> servers = new HashMap<>();
        Map<String, PeerAddress> addresses = new HashMap<>();
        Map<String, RaftNode> nodes = new HashMap<>();
        Map<String, LogBroker> brokers = new HashMap<>();
        Map<String, List<LogEntry>> applied = new HashMap<>();

        try {
            // 1. Bind ephemeral gRPC servers first so every node knows its peers' ports
            for (String id : nodeIds) {
                AtomicReference<RaftRpcHandler> ref = new AtomicReference<>();
                delegates.put(id, ref);
                GrpcRaftServer server = GrpcRaftServer.start(0, new RaftRpcHandler() {
                    @Override
                    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
                        RaftRpcHandler target = ref.get();
                        if (target == null) {
                            return new RequestVoteResponse(0L, false);
                        }
                        return target.handleRequestVote(request);
                    }

                    @Override
                    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
                        RaftRpcHandler target = ref.get();
                        if (target == null) {
                            return new AppendEntriesResponse(0L, false, 0L);
                        }
                        return target.handleAppendEntries(request);
                    }
                });
                servers.put(id, server);
                addresses.put(id, new PeerAddress(id, "127.0.0.1", server.port()));
            }

            // 2. Construct Raft nodes, transports, and brokers
            for (String id : nodeIds) {
                List<String> peerIds = nodeIds.stream().filter(p -> !p.equals(id)).toList();
                Map<String, PeerAddress> peerMap = new HashMap<>();
                for (String peerId : peerIds) {
                    peerMap.put(peerId, addresses.get(peerId));
                }

                List<LogEntry> nodeApplied = new CopyOnWriteArrayList<>();
                applied.put(id, nodeApplied);

                RaftConfig config = new RaftConfig(
                        id,
                        peerIds,
                        Duration.ofMillis(80),
                        Duration.ofMillis(160),
                        Duration.ofMillis(25));

                RaftNode node = new RaftNode(
                        config,
                        SegmentedWal.open(tempDir.resolve(id + "/wal")),
                        FileRaftStateStore.open(tempDir.resolve(id + "/raft-state.bin")),
                        new GrpcRaftTransport(peerMap, Duration.ofMillis(400)),
                        nodeApplied::add);

                delegates.get(id).set(node);
                nodes.put(id, node);
                brokers.put(id, new LogBroker(node));
            }

            // 3. Start background timers and await automatic leader election
            nodes.values().forEach(RaftNode::start);
            String firstLeader = awaitLeader(nodes, null, Duration.ofSeconds(5));

            // 4. Append records through the leader broker over real gRPC (index 1 is leader no-op)
            LogBroker leaderBroker = brokers.get(firstLeader);
            long off1 = leaderBroker.append(bytes("grpc-msg-1")).get(5, TimeUnit.SECONDS);
            long off2 = leaderBroker.append(bytes("grpc-msg-2")).get(5, TimeUnit.SECONDS);
            assertThat(off1).isGreaterThanOrEqualTo(2L);
            assertThat(off2).isEqualTo(off1 + 1L);

            // Wait for all 3 nodes to apply up through off2
            awaitCondition(() -> nodeIds.stream().allMatch(id -> nodes.get(id).lastApplied() >= off2),
                    Duration.ofSeconds(5));

            for (String id : nodeIds) {
                assertThat(brokers.get(id).readRange(off1, off2))
                        .extracting(LogEntry::payload)
                        .containsExactly(bytes("grpc-msg-1"), bytes("grpc-msg-2"));
            }

            // 5. Kill the current leader and verify surviving 2 nodes elect a new leader and commit writes
            servers.remove(firstLeader).close();
            brokers.remove(firstLeader).close();
            nodes.remove(firstLeader).close();

            String secondLeader = awaitLeader(nodes, firstLeader, Duration.ofSeconds(5));
            assertThat(secondLeader).isNotEqualTo(firstLeader);

            long off3 = brokers.get(secondLeader).append(bytes("after-crash-msg-3"))
                    .get(5, TimeUnit.SECONDS);
            assertThat(off3).isGreaterThan(off2);

            awaitCondition(() -> nodes.keySet().stream().allMatch(id -> nodes.get(id).lastApplied() >= off3),
                    Duration.ofSeconds(5));

            for (String survivingId : nodes.keySet()) {
                assertThat(brokers.get(survivingId).read(off1)).map(LogEntry::payload).contains(bytes("grpc-msg-1"));
                assertThat(brokers.get(survivingId).read(off2)).map(LogEntry::payload).contains(bytes("grpc-msg-2"));
                assertThat(brokers.get(survivingId).read(off3)).map(LogEntry::payload).contains(bytes("after-crash-msg-3"));
            }
        } finally {
            for (LogBroker broker : brokers.values()) {
                broker.close();
            }
            for (GrpcRaftServer server : servers.values()) {
                server.close();
            }
            for (RaftNode node : nodes.values()) {
                node.close();
            }
        }
    }

    @Test
    void recoversDurableWalAndHardStateAcrossFullThreeNodeClusterRestart() throws Exception {
        List<String> nodeIds = List.of("n1", "n2", "n3");
        Path clusterRoot = tempDir.resolve("full-restart");
        long termBeforeRestart;
        long idx1;
        long idx2;

        // Boot #1: elect leader, commit 2 entries across all 3 nodes, then shut down every node
        Map<String, GrpcRaftServer> servers1 = new HashMap<>();
        Map<String, RaftNode> nodes1 = new HashMap<>();
        Map<String, LogBroker> brokers1 = new HashMap<>();
        Map<String, List<LogEntry>> applied1 = new HashMap<>();
        try {
            bootCluster(nodeIds, clusterRoot, servers1, nodes1, brokers1, applied1);
            String leader1 = awaitLeader(nodes1, null, Duration.ofSeconds(5));
            idx1 = brokers1.get(leader1).append(bytes("persist-1")).get(5, TimeUnit.SECONDS);
            idx2 = brokers1.get(leader1).append(bytes("persist-2")).get(5, TimeUnit.SECONDS);
            assertThat(idx1).isGreaterThanOrEqualTo(2L);
            assertThat(idx2).isEqualTo(idx1 + 1L);

            awaitCondition(() -> nodeIds.stream().allMatch(id -> nodes1.get(id).lastApplied() >= idx2),
                    Duration.ofSeconds(5));
            termBeforeRestart = nodes1.get(leader1).currentTerm();
        } finally {
            closeCluster(servers1, nodes1, brokers1);
        }

        // Boot #2: reopen all 3 nodes from the exact same WAL & FileRaftStateStore paths
        Map<String, GrpcRaftServer> servers2 = new HashMap<>();
        Map<String, RaftNode> nodes2 = new HashMap<>();
        Map<String, LogBroker> brokers2 = new HashMap<>();
        Map<String, List<LogEntry>> applied2 = new HashMap<>();
        try {
            bootCluster(nodeIds, clusterRoot, servers2, nodes2, brokers2, applied2);

            for (String id : nodeIds) {
                assertThat(nodes2.get(id).currentTerm()).isGreaterThanOrEqualTo(termBeforeRestart);
                assertThat(nodes2.get(id).lastLogIndex()).isGreaterThanOrEqualTo(idx2);
            }

            // Raft §5.4.2 no-op commit liveness: after restart & election, prior committed history
            // must become readable immediately WITHOUT submitting any new client write!
            String leader2 = awaitLeader(nodes2, null, Duration.ofSeconds(5));
            awaitCondition(() -> nodeIds.stream().allMatch(id -> brokers2.get(id).highWatermark() >= idx2),
                    Duration.ofSeconds(5));
            for (String id : nodeIds) {
                assertThat(brokers2.get(id).read(idx1)).map(LogEntry::payload).contains(bytes("persist-1"));
                assertThat(brokers2.get(id).read(idx2)).map(LogEntry::payload).contains(bytes("persist-2"));
            }

            long idx3 = brokers2.get(leader2).append(bytes("persist-3-after-restart"))
                    .get(5, TimeUnit.SECONDS);
            assertThat(idx3).isGreaterThan(idx2);

            awaitCondition(() -> nodeIds.stream().allMatch(id -> nodes2.get(id).lastApplied() >= idx3),
                    Duration.ofSeconds(5));

            for (String id : nodeIds) {
                assertThat(brokers2.get(id).read(idx1)).map(LogEntry::payload).contains(bytes("persist-1"));
                assertThat(brokers2.get(id).read(idx2)).map(LogEntry::payload).contains(bytes("persist-2"));
                assertThat(brokers2.get(id).read(idx3)).map(LogEntry::payload)
                        .contains(bytes("persist-3-after-restart"));
            }
        } finally {
            closeCluster(servers2, nodes2, brokers2);
        }
    }

    private static void bootCluster(
            List<String> nodeIds,
            Path rootDir,
            Map<String, GrpcRaftServer> servers,
            Map<String, RaftNode> nodes,
            Map<String, LogBroker> brokers,
            Map<String, List<LogEntry>> applied) throws Exception {
        Map<String, AtomicReference<RaftRpcHandler>> delegates = new HashMap<>();
        Map<String, PeerAddress> addresses = new HashMap<>();

        for (String id : nodeIds) {
            AtomicReference<RaftRpcHandler> ref = new AtomicReference<>();
            delegates.put(id, ref);
            GrpcRaftServer server = GrpcRaftServer.start(0, new RaftRpcHandler() {
                @Override
                public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
                    RaftRpcHandler target = ref.get();
                    return target == null ? new RequestVoteResponse(0L, false) : target.handleRequestVote(request);
                }

                @Override
                public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
                    RaftRpcHandler target = ref.get();
                    return target == null ? new AppendEntriesResponse(0L, false, 0L) : target.handleAppendEntries(request);
                }
            });
            servers.put(id, server);
            addresses.put(id, new PeerAddress(id, "127.0.0.1", server.port()));
        }

        for (String id : nodeIds) {
            List<String> peerIds = nodeIds.stream().filter(p -> !p.equals(id)).toList();
            Map<String, PeerAddress> peerMap = new HashMap<>();
            for (String peerId : peerIds) {
                peerMap.put(peerId, addresses.get(peerId));
            }
            List<LogEntry> nodeApplied = new CopyOnWriteArrayList<>();
            applied.put(id, nodeApplied);

            RaftConfig config = new RaftConfig(
                    id, peerIds, Duration.ofMillis(80), Duration.ofMillis(160), Duration.ofMillis(25));
            RaftNode node = new RaftNode(
                    config,
                    SegmentedWal.open(rootDir.resolve(id + "/wal")),
                    FileRaftStateStore.open(rootDir.resolve(id + "/raft-state.bin")),
                    new GrpcRaftTransport(peerMap, Duration.ofMillis(400)),
                    nodeApplied::add);
            delegates.get(id).set(node);
            nodes.put(id, node);
            brokers.put(id, new LogBroker(node));
        }

        nodes.values().forEach(RaftNode::start);
    }

    private static void closeCluster(
            Map<String, GrpcRaftServer> servers,
            Map<String, RaftNode> nodes,
            Map<String, LogBroker> brokers) throws Exception {
        for (LogBroker broker : brokers.values()) {
            broker.close();
        }
        for (GrpcRaftServer server : servers.values()) {
            server.close();
        }
        for (RaftNode node : nodes.values()) {
            node.close();
        }
    }

    private static String awaitLeader(
            Map<String, RaftNode> nodes, String excludedId, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            for (Map.Entry<String, RaftNode> entry : nodes.entrySet()) {
                if (entry.getKey().equals(excludedId)) {
                    continue;
                }
                if (entry.getValue().role() == RaftRole.LEADER) {
                    return entry.getKey();
                }
            }
            Thread.sleep(15);
        }
        throw new AssertionError("No leader elected within " + timeout);
    }

    private static void awaitCondition(Check condition, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.evaluate()) {
                return;
            }
            Thread.sleep(15);
        }
        throw new AssertionError("Condition not met within " + timeout);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @FunctionalInterface
    private interface Check {
        boolean evaluate();
    }
}
