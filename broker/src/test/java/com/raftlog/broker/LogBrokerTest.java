package com.raftlog.broker;

import com.raftlog.raft.FileRaftStateStore;
import com.raftlog.raft.NotLeaderException;
import com.raftlog.raft.RaftConfig;
import com.raftlog.raft.RaftNode;
import com.raftlog.raft.RaftRpcHandler;
import com.raftlog.raft.RaftStateStore;
import com.raftlog.raft.RaftTransport;
import com.raftlog.raft.RequestVoteRequest;
import com.raftlog.raft.RequestVoteResponse;
import com.raftlog.raft.AppendEntriesRequest;
import com.raftlog.raft.AppendEntriesResponse;
import com.raftlog.storage.LogEntry;
import com.raftlog.storage.SegmentedWal;
import com.raftlog.storage.WriteAheadLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for the client-facing {@link LogBroker} API built on top of {@link RaftNode}.
 */
class LogBrokerTest {

    @TempDir
    Path tempDir;

    @Test
    void appendsThroughLeaderAndExposesOnlyCommittedEntriesUpToHighWatermark() throws Exception {
        BrokerTestNetwork net = new BrokerTestNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        try (RaftNode n1 = createNode("n1", nodes, net);
             RaftNode n2 = createNode("n2", nodes, net);
             RaftNode n3 = createNode("n3", nodes, net);
             LogBroker broker1 = new LogBroker(n1);
             LogBroker broker2 = new LogBroker(n2)) {

            n1.startElection();
            n1.sendHeartbeats();

            assertThat(broker1.leaderId()).contains("n1");
            assertThat(broker2.leaderId()).contains("n1");

            // Commit two client records via leader broker
            CompletableFuture<Long> offset1 = broker1.append(bytes("event-1"));
            CompletableFuture<Long> offset2 = broker1.append(bytes("event-2"));
            n1.sendHeartbeats();
            n1.sendHeartbeats();

            long idx1 = offset1.get();
            long idx2 = offset2.get();

            assertThat(broker1.highWatermark()).isGreaterThanOrEqualTo(idx2);
            assertThat(n3.commitIndex()).isEqualTo(idx2);
            assertThat(broker1.read(idx1)).map(LogEntry::payload).contains(bytes("event-1"));
            assertThat(broker1.read(idx2)).map(LogEntry::payload).contains(bytes("event-2"));
            assertThat(broker1.readRange(idx1, idx2))
                    .extracting(LogEntry::payload)
                    .containsExactly(bytes("event-1"), bytes("event-2"));

            // Isolate leader and append an uncommitted record: read() must NOT expose it
            net.isolate("n1");
            CompletableFuture<Long> uncommitted = broker1.append(bytes("uncommitted-event"));
            n1.sendHeartbeats();

            assertThat(uncommitted.isDone()).isFalse();
            assertThat(broker1.highWatermark()).isEqualTo(idx2);
            assertThat(broker1.read(idx2 + 1)).isEmpty();
            assertThat(broker1.readRange(idx1, idx2 + 5))
                    .extracting(LogEntry::payload)
                    .containsExactly(bytes("event-1"), bytes("event-2"));
        }
    }

    @Test
    void followerBrokerRejectsAppendsWithNotLeaderExceptionAndLeaderHint() throws IOException {
        BrokerTestNetwork net = new BrokerTestNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        try (RaftNode n1 = createNode("n1", nodes, net);
             RaftNode n2 = createNode("n2", nodes, net);
             RaftNode n3 = createNode("n3", nodes, net);
             LogBroker followerBroker = new LogBroker(n2)) {

            n1.startElection();
            n1.sendHeartbeats();
            assertThat(n3.leaderId()).contains("n1");

            assertThatThrownBy(() -> followerBroker.append(bytes("rejected")).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(NotLeaderException.class)
                    .cause()
                    .satisfies(e -> assertThat(((NotLeaderException) e).leaderHint()).contains("n1"));
        }
    }

    @Test
    void servesCommittedHistoryAfterLeaderFailover() throws Exception {
        BrokerTestNetwork net = new BrokerTestNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        try (RaftNode n1 = createNode("n1", nodes, net);
             RaftNode n2 = createNode("n2", nodes, net);
             RaftNode n3 = createNode("n3", nodes, net);
             LogBroker broker1 = new LogBroker(n1);
             LogBroker broker2 = new LogBroker(n2)) {

            n1.startElection();
            CompletableFuture<Long> first = broker1.append(bytes("before-failover"));
            n1.sendHeartbeats();
            n1.sendHeartbeats();
            long idx1 = first.get();

            // Simulate leader crash by isolating n1; elect n2 as new leader
            net.isolate("n1");
            n2.startElection();

            CompletableFuture<Long> second = broker2.append(bytes("after-failover"));
            n2.sendHeartbeats();
            n2.sendHeartbeats();
            long idx2 = second.get();

            assertThat(broker2.leaderId()).contains("n2");
            assertThat(n3.commitIndex()).isEqualTo(idx2);
            assertThat(broker2.read(idx1)).map(LogEntry::payload).contains(bytes("before-failover"));
            assertThat(broker2.read(idx2)).map(LogEntry::payload).contains(bytes("after-failover"));
        }
    }

    @Test
    void rejectsNullPayloadAndAllOperationsAfterClose() throws IOException {
        BrokerTestNetwork net = new BrokerTestNetwork();
        List<String> nodes = List.of("n1");

        try (RaftNode n1 = createNode("n1", nodes, net)) {
            LogBroker broker = new LogBroker(n1);
            assertThatThrownBy(() -> broker.append(null))
                    .isInstanceOf(NullPointerException.class);

            broker.close();
            broker.close(); // idempotent

            assertThatThrownBy(() -> broker.append(bytes("after-close")).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> broker.readLinearizable(1L).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> broker.readRangeLinearizable(1L, 5L).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> broker.read(1L))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> broker.readRange(1L, 5L))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(broker::highWatermark)
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(broker::leaderId)
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void linearizableReadPreventsPartitionedLeaderFromServingStaleData() throws Exception {
        BrokerTestNetwork net = new BrokerTestNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");

        try (RaftNode n1 = createNode("n1", nodes, net);
             RaftNode n2 = createNode("n2", nodes, net);
             RaftNode n3 = createNode("n3", nodes, net);
             LogBroker broker1 = new LogBroker(n1);
             LogBroker broker2 = new LogBroker(n2)) {

            n1.startElection();
            CompletableFuture<Long> f1 = broker1.append(bytes("committed-v1"));
            n1.sendHeartbeats();
            n1.sendHeartbeats();
            long idx1 = f1.get();

            // Healthy leader serves linearizable reads; follower rejects with NotLeaderException("n1")
            assertThat(broker1.readLinearizable(idx1).get())
                    .map(LogEntry::payload).contains(bytes("committed-v1"));
            assertThat(broker1.readRangeLinearizable(idx1, idx1).get())
                    .extracting(LogEntry::payload).containsExactly(bytes("committed-v1"));
            assertThatThrownBy(() -> broker2.readLinearizable(idx1).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(NotLeaderException.class);

            // Partition n1 from {n2, n3}: readLocal still reads local WAL, but readLinearizable MUST fail!
            net.isolate("n1");
            assertThat(broker1.readLocal(idx1)).map(LogEntry::payload).contains(bytes("committed-v1"));
            assertThatThrownBy(() -> broker1.readLinearizable(idx1).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IOException.class);
            assertThatThrownBy(() -> broker1.readRangeLinearizable(idx1, idx1).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IOException.class);

            // New leader n2 commits v2 on majority {n2, n3} and serves fresh linearizable reads
            n2.startElection();
            CompletableFuture<Long> f2 = broker2.append(bytes("committed-v2"));
            n2.sendHeartbeats();
            n2.sendHeartbeats();
            long idx2 = f2.get();

            assertThat(n3.commitIndex()).isEqualTo(idx2);
            assertThat(broker2.readLinearizable(idx2).get())
                    .map(LogEntry::payload).contains(bytes("committed-v2"));
        }
    }

    private RaftNode createNode(String nodeId, List<String> allNodes, BrokerTestNetwork net)
            throws IOException {
        WriteAheadLog wal = SegmentedWal.open(tempDir.resolve(nodeId + "-wal"));
        RaftStateStore stateStore = FileRaftStateStore.open(tempDir.resolve(nodeId + "-state.bin"));
        List<String> peers = allNodes.stream().filter(id -> !id.equals(nodeId)).toList();
        RaftConfig config = new RaftConfig(
                nodeId,
                peers,
                Duration.ofMillis(150),
                Duration.ofMillis(300),
                Duration.ofMillis(50));
        RaftNode node = new RaftNode(config, wal, stateStore, net.transportFor(nodeId), entry -> {});
        net.register(nodeId, node);
        return node;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static final class BrokerTestNetwork {
        private final Map<String, RaftRpcHandler> handlers = new HashMap<>();
        private final Set<String> isolatedNodes = new HashSet<>();

        void register(String nodeId, RaftRpcHandler handler) {
            handlers.put(nodeId, handler);
        }

        void isolate(String nodeId) {
            isolatedNodes.add(nodeId);
        }

        RaftTransport transportFor(String senderId) {
            return new RaftTransport() {
                @Override
                public CompletableFuture<RequestVoteResponse> sendRequestVote(
                        String peerId, RequestVoteRequest request) {
                    if (isolatedNodes.contains(senderId) || isolatedNodes.contains(peerId)) {
                        return CompletableFuture.failedFuture(new IOException("Network partition"));
                    }
                    return CompletableFuture.completedFuture(handlers.get(peerId).handleRequestVote(request));
                }

                @Override
                public CompletableFuture<AppendEntriesResponse> sendAppendEntries(
                        String peerId, AppendEntriesRequest request) {
                    if (isolatedNodes.contains(senderId) || isolatedNodes.contains(peerId)) {
                        return CompletableFuture.failedFuture(new IOException("Network partition"));
                    }
                    return CompletableFuture.completedFuture(handlers.get(peerId).handleAppendEntries(request));
                }

                @Override
                public void close() {
                }
            };
        }
    }
}
