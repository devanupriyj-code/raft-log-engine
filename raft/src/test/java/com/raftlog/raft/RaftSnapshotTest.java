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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Phase 3 TDD tests for Raft log compaction and {@code InstallSnapshot} catch-up for lagging
 * followers whose {@code nextIndex} precedes the leader's compacted log prefix (Raft §7).
 */
class RaftSnapshotTest {

    @TempDir
    Path tempDir;

    @Test
    void leaderSnapshotsCompactsWalAndCatchesUpLaggingFollowerViaInstallSnapshot() throws Exception {
        SnapshotTestNetwork net = new SnapshotTestNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");
        KvStateMachine sm1 = new KvStateMachine();
        KvStateMachine sm2 = new KvStateMachine();
        KvStateMachine sm3 = new KvStateMachine();

        try (RaftNode n1 = createNode("n1", nodes, net, sm1);
             RaftNode n2 = createNode("n2", nodes, net, sm2);
             RaftNode n3 = createNode("n3", nodes, net, sm3)) {

            // Isolate n3 before writes so it falls behind the compacted prefix
            net.isolate("n3");

            n1.startElection();
            assertThat(n1.role()).isEqualTo(RaftRole.LEADER);

            // Commit 6 entries on {n1, n2} across multiple WAL segments
            for (int i = 1; i <= 6; i++) {
                CompletableFuture<Long> f = n1.propose(bytes("k" + i + "=v" + i));
                n1.sendHeartbeats();
                n1.sendHeartbeats();
                assertThat(f.get()).isEqualTo(i);
            }

            // Leader takes a snapshot at index 6 and compacts its WAL prefix
            Snapshot snapshot = n1.takeSnapshot();
            assertThat(snapshot.lastIncludedIndex()).isEqualTo(6L);
            assertThat(snapshot.lastIncludedTerm()).isEqualTo(1L);

            // Commit one more post-snapshot entry (index 7) on {n1, n2}
            CompletableFuture<Long> f7 = n1.propose(bytes("k7=v7"));
            n1.sendHeartbeats();
            n1.sendHeartbeats();
            assertThat(f7.get()).isEqualTo(7L);

            // Reconnect n3: leader must send InstallSnapshot(lastIncludedIndex=6), then AppendEntries(7)
            net.heal("n3");
            for (int round = 0; round < 5; round++) {
                n1.sendHeartbeats();
            }

            assertThat(n2.commitIndex()).isEqualTo(7L);
            assertThat(n3.commitIndex()).isEqualTo(7L);
            assertThat(n3.lastApplied()).isEqualTo(7L);
            assertThat(sm3.snapshotMap()).isEqualTo(sm1.snapshotMap());
            assertThat(sm2.snapshotMap()).isEqualTo(sm1.snapshotMap());
            assertThat(sm3.snapshotMap()).containsEntry("k1", "v1").containsEntry("k7", "v7");
        }
    }

    @Test
    void followerRejectsStaleTermOrOlderInstallSnapshotWithoutOverwritingState() throws Exception {
        SnapshotTestNetwork net = new SnapshotTestNetwork();
        List<String> nodes = List.of("n1", "n2", "n3");
        KvStateMachine sm1 = new KvStateMachine();
        KvStateMachine sm2 = new KvStateMachine();
        KvStateMachine sm3 = new KvStateMachine();

        try (RaftNode n1 = createNode("n1", nodes, net, sm1);
             RaftNode n2 = createNode("n2", nodes, net, sm2);
             RaftNode n3 = createNode("n3", nodes, net, sm3)) {

            n1.startElection(); // term 1
            CompletableFuture<Long> f1 = n1.propose(bytes("a=1"));
            CompletableFuture<Long> f2 = n1.propose(bytes("b=2"));
            n1.sendHeartbeats();
            n1.sendHeartbeats();
            assertThat(f1.get()).isEqualTo(1L);
            assertThat(f2.get()).isEqualTo(2L);
            assertThat(n2.commitIndex()).isEqualTo(2L);
            assertThat(n3.commitIndex()).isEqualTo(2L);

            // Stale term (0 < 1) must be rejected
            InstallSnapshotResponse staleTerm = n2.handleInstallSnapshot(
                    new InstallSnapshotRequest(0L, "n1", 5L, 0L, bytes("stale=1")));
            assertThat(staleTerm.accepted()).isFalse();
            assertThat(staleTerm.term()).isEqualTo(1L);

            // Older snapshot (lastIncludedIndex=1 <= commitIndex=2) must not overwrite newer state
            InstallSnapshotResponse older = n2.handleInstallSnapshot(
                    new InstallSnapshotRequest(1L, "n1", 1L, 1L, bytes("a=OLD")));
            assertThat(older.accepted()).isFalse();
            assertThat(sm2.snapshotMap()).containsEntry("a", "1").containsEntry("b", "2");
        }
    }

    private RaftNode createNode(
            String nodeId, List<String> allNodes, SnapshotTestNetwork net, SnapshotStateMachine sm)
            throws IOException {
        WriteAheadLog wal = SegmentedWal.open(tempDir.resolve(nodeId + "-wal"), 100L);
        RaftStateStore stateStore = FileRaftStateStore.open(tempDir.resolve(nodeId + "-state.bin"));
        SnapshotStore snapshotStore = FileSnapshotStore.open(tempDir.resolve(nodeId + "-snapshot.bin"));
        List<String> peers = allNodes.stream().filter(id -> !id.equals(nodeId)).toList();
        RaftConfig config = new RaftConfig(
                nodeId, peers, Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50));
        RaftNode node = new RaftNode(config, wal, stateStore, snapshotStore, net.transportFor(nodeId), sm);
        net.register(nodeId, node);
        return node;
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /** Simple deterministic KV state machine supporting snapshots for testing. */
    private static final class KvStateMachine implements SnapshotStateMachine {
        private final TreeMap<String, String> state = new TreeMap<>();

        @Override
        public void apply(LogEntry entry) {
            if (entry.payloadLength() == 0) {
                return;
            }
            String cmd = new String(entry.payload(), StandardCharsets.UTF_8);
            int eq = cmd.indexOf('=');
            if (eq > 0) {
                state.put(cmd.substring(0, eq), cmd.substring(eq + 1));
            }
        }

        @Override
        public byte[] takeSnapshot() {
            StringBuilder sb = new StringBuilder();
            for (Map.Entry<String, String> e : state.entrySet()) {
                sb.append(e.getKey()).append('=').append(e.getValue()).append('\n');
            }
            return sb.toString().getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public void restoreSnapshot(byte[] data) {
            state.clear();
            String content = new String(data, StandardCharsets.UTF_8);
            for (String line : content.split("\n")) {
                int eq = line.indexOf('=');
                if (eq > 0) {
                    state.put(line.substring(0, eq), line.substring(eq + 1));
                }
            }
        }

        Map<String, String> snapshotMap() {
            return Map.copyOf(state);
        }
    }

    private static final class SnapshotTestNetwork {
        private final Map<String, RaftRpcHandler> handlers = new HashMap<>();
        private final Set<String> isolatedNodes = new HashSet<>();

        void register(String nodeId, RaftRpcHandler handler) {
            handlers.put(nodeId, handler);
        }

        void isolate(String nodeId) {
            isolatedNodes.add(nodeId);
        }

        void heal(String nodeId) {
            isolatedNodes.remove(nodeId);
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
                public CompletableFuture<InstallSnapshotResponse> sendInstallSnapshot(
                        String peerId, InstallSnapshotRequest request) {
                    if (isolatedNodes.contains(senderId) || isolatedNodes.contains(peerId)) {
                        return CompletableFuture.failedFuture(new IOException("Network partition"));
                    }
                    return CompletableFuture.completedFuture(handlers.get(peerId).handleInstallSnapshot(request));
                }

                @Override
                public void close() {
                }
            };
        }
    }
}
