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

            // 4. Append records through the leader broker over real gRPC
            LogBroker leaderBroker = brokers.get(firstLeader);
            long off1 = leaderBroker.append(bytes("grpc-msg-1")).get(5, TimeUnit.SECONDS);
            long off2 = leaderBroker.append(bytes("grpc-msg-2")).get(5, TimeUnit.SECONDS);
            assertThat(off1).isEqualTo(1L);
            assertThat(off2).isEqualTo(2L);

            // Wait for all 3 nodes to apply both committed entries
            awaitCondition(() -> nodeIds.stream().allMatch(id -> applied.get(id).size() >= 2),
                    Duration.ofSeconds(5));

            for (String id : nodeIds) {
                assertThat(brokers.get(id).readRange(1L, 2L))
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
            assertThat(off3).isEqualTo(3L);

            awaitCondition(() -> nodes.keySet().stream().allMatch(id -> applied.get(id).size() >= 3),
                    Duration.ofSeconds(5));

            for (String survivingId : nodes.keySet()) {
                assertThat(brokers.get(survivingId).readRange(1L, 3L))
                        .extracting(LogEntry::payload)
                        .containsExactly(
                                bytes("grpc-msg-1"),
                                bytes("grpc-msg-2"),
                                bytes("after-crash-msg-3"));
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
