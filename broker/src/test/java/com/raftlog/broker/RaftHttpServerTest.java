package com.raftlog.broker;

import com.raftlog.raft.AppendEntriesRequest;
import com.raftlog.raft.AppendEntriesResponse;
import com.raftlog.raft.FileRaftStateStore;
import com.raftlog.raft.FileSnapshotStore;
import com.raftlog.raft.PeerAddress;
import com.raftlog.raft.RaftConfig;
import com.raftlog.raft.RaftNode;
import com.raftlog.raft.RaftRole;
import com.raftlog.raft.RaftRpcHandler;
import com.raftlog.raft.RequestVoteRequest;
import com.raftlog.raft.RequestVoteResponse;
import com.raftlog.raft.Snapshot;
import com.raftlog.storage.LogEntry;
import com.raftlog.storage.SegmentedWal;
import com.raftlog.transport.GrpcRaftServer;
import com.raftlog.transport.GrpcRaftTransport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration tests for {@link RaftHttpServer} and {@link RaftNodeServerMain} configuration parsing.
 */
class RaftHttpServerTest {

    @TempDir
    Path tempDir;

    @Test
    void parsesPeerListAndRejectsMalformedEntries() {
        assertThat(RaftNodeServerMain.parsePeers("")).isEmpty();
        assertThat(RaftNodeServerMain.parsePeers("   ")).isEmpty();

        Map<String, PeerAddress> parsed = RaftNodeServerMain.parsePeers(
                "node-2=node-2:7001, node-3=10.0.0.3:7002");
        assertThat(parsed).containsOnlyKeys("node-2", "node-3");
        assertThat(parsed.get("node-2")).isEqualTo(new PeerAddress("node-2", "node-2", 7001));
        assertThat(parsed.get("node-3")).isEqualTo(new PeerAddress("node-3", "10.0.0.3", 7002));

        assertThatThrownBy(() -> RaftNodeServerMain.parsePeers("invalid-peer"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void reopensNodeWalCleanlyAfterSnapshotCompactsInitialSegment() throws Exception {
        Path nodeDir = tempDir.resolve("restarted-node");
        Path walDir = nodeDir.resolve("wal");
        FileSnapshotStore snapshotStore = FileSnapshotStore.open(nodeDir.resolve("snapshot.bin"));

        try (SegmentedWal wal = SegmentedWal.open(walDir, 100L)) {
            for (int i = 1; i <= 6; i++) {
                wal.append(new LogEntry(1L, i, String.format("entry---%08d", i).getBytes(StandardCharsets.UTF_8)));
            }
            snapshotStore.save(new Snapshot(4L, 1L, "snap-state".getBytes(StandardCharsets.UTF_8)));
            wal.truncatePrefix(4L);
        }

        // Restarting via RaftNodeServerMain.openWalForNode must use snapshot boundary instead of failing on baseIndex=1
        try (SegmentedWal reopened = RaftNodeServerMain.openWalForNode(nodeDir, snapshotStore)) {
            assertThat(reopened.firstIndex()).isEqualTo(5L);
            assertThat(reopened.lastIndex()).isEqualTo(6L);
            assertThat(reopened.read(5L)).isPresent();
        }
    }

    @Test
    void cleansUpGrpcServerAndWalLockWhenHttpBindFailsDuringStartup() throws Exception {
        Path nodeDir = tempDir.resolve("partial-startup-node");
        int raftPort;
        try (ServerSocket freeRaft = new ServerSocket(0)) {
            raftPort = freeRaft.getLocalPort();
        }

        // Hold an HTTP port open to force RaftHttpServer.start() to fail after gRPC & WAL opened
        try (ServerSocket occupiedHttp = new ServerSocket(0)) {
            int busyHttpPort = occupiedHttp.getLocalPort();
            assertThatThrownBy(() -> RaftNodeServerMain.startNode(
                    "node-fail", raftPort, busyHttpPort, nodeDir, Map.of(), 300L, 600L, 100L))
                    .isInstanceOf(IOException.class);
        }

        // gRPC port and WAL exclusive directory lock must both be released cleanly
        try (ServerSocket reboundRaft = new ServerSocket(raftPort)) {
            assertThat(reboundRaft.getLocalPort()).isEqualTo(raftPort);
        }
        try (SegmentedWal wal = SegmentedWal.open(nodeDir.resolve("wal"))) {
            assertThat(wal.lastIndex()).isZero();
        }
    }

    @Test
    void escapesControlCharactersInNodeIdsAndLeaderHints() throws Exception {
        String nodeId = "n\"\\\b\f\n\r\t\0\037 雪";
        String escapedId = "n\\\"\\\\\\b\\f\\n\\r\\t\\u0000\\u001f 雪";
        String leaderId = "leader\n1";
        RaftConfig config = new RaftConfig(
                nodeId, List.of(leaderId), Duration.ofMillis(100), Duration.ofMillis(200), Duration.ofMillis(50));
        try (RaftNode node = new RaftNode(
                config,
                SegmentedWal.open(tempDir.resolve("wal")),
                FileRaftStateStore.open(tempDir.resolve("state.bin")),
                new GrpcRaftTransport(Map.of(), Duration.ofMillis(200)),
                entry -> {});
             LogBroker broker = new LogBroker(node);
             RaftHttpServer http = RaftHttpServer.start(0, node, broker);
             HttpClient client = HttpClient.newHttpClient()) {
            node.handleAppendEntries(new AppendEntriesRequest(1L, leaderId, 0L, 0L, List.of(), 0L));
            String base = "http://127.0.0.1:" + http.port();
            for (String path : List.of("/health", "/status")) {
                HttpResponse<String> response = client.send(
                        HttpRequest.newBuilder(URI.create(base + path)).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(response.statusCode()).isEqualTo(200);
                assertThat(response.body()).contains(
                        "\"nodeId\":\"" + escapedId + "\"", "\"leaderId\":\"leader\\n1\"");
            }

            HttpResponse<String> append = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/append"))
                            .POST(HttpRequest.BodyPublishers.ofString("entry")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(append.statusCode()).isEqualTo(503);
            assertThat(append.body()).isEqualTo("{\"error\":\"NOT_LEADER\",\"leaderHint\":\"leader\\n1\"}");
            assertThat(append.headers().firstValue("X-Raft-Leader")).isEmpty();

            // Non-ISO-8859-1 leader IDs (> U+00FF) must also keep the 503 JSON hint instead of throwing 400
            node.handleAppendEntries(new AppendEntriesRequest(2L, "leader雪", 0L, 0L, List.of(), 0L));
            HttpResponse<String> unicodeAppend = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/append"))
                            .POST(HttpRequest.BodyPublishers.ofString("entry")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(unicodeAppend.statusCode()).isEqualTo(503);
            assertThat(unicodeAppend.body()).isEqualTo("{\"error\":\"NOT_LEADER\",\"leaderHint\":\"leader雪\"}");
            assertThat(unicodeAppend.headers().firstValue("X-Raft-Leader")).isEmpty();
        }
    }

    @Test
    void rejectsOversizedAppendPayloadWith413() throws Exception {
        RaftConfig singleNodeCfg = new RaftConfig(
                "n1", List.of(), Duration.ofMillis(100), Duration.ofMillis(200), Duration.ofMillis(50));
        try (RaftNode node = new RaftNode(
                singleNodeCfg,
                SegmentedWal.open(tempDir.resolve("cap-http-wal")),
                FileRaftStateStore.open(tempDir.resolve("cap-http-state.bin")),
                new GrpcRaftTransport(Map.of(), Duration.ofMillis(200)),
                entry -> {});
             LogBroker broker = new LogBroker(node);
             RaftHttpServer http = RaftHttpServer.start(0, node, broker, 64)) {

            node.startElection(); // single-node immediate leader
            HttpClient client = HttpClient.newHttpClient();
            String base = "http://127.0.0.1:" + http.port();

            // Exact limit (64 bytes) succeeds
            HttpResponse<String> ok = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/append"))
                            .POST(HttpRequest.BodyPublishers.ofByteArray(new byte[64]))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(ok.statusCode()).isEqualTo(200);

            // Exceeding limit (65 bytes) returns 413 Payload Too Large
            HttpResponse<String> tooLarge = client.send(
                    HttpRequest.newBuilder(URI.create(base + "/append"))
                            .POST(HttpRequest.BodyPublishers.ofByteArray(new byte[65]))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(tooLarge.statusCode()).isEqualTo(413);
            assertThat(tooLarge.body()).contains("PAYLOAD_TOO_LARGE");
        }
    }

    @Test
    void returns503CleanlyWithoutHangingWhenBrokerIsClosed() throws Exception {
        RaftConfig singleNodeCfg = new RaftConfig(
                "n1", List.of(), Duration.ofMillis(100), Duration.ofMillis(200), Duration.ofMillis(50));
        try (RaftNode node = new RaftNode(
                singleNodeCfg,
                SegmentedWal.open(tempDir.resolve("closed-http-wal")),
                FileRaftStateStore.open(tempDir.resolve("closed-http-state.bin")),
                new GrpcRaftTransport(Map.of(), Duration.ofMillis(200)),
                entry -> {})) {
            LogBroker broker = new LogBroker(node);
            try (RaftHttpServer http = RaftHttpServer.start(0, node, broker)) {
                broker.close(); // simulate mid-shutdown closed broker
                HttpClient client = HttpClient.newHttpClient();
                String base = "http://127.0.0.1:" + http.port();

                HttpResponse<String> health = client.send(
                        HttpRequest.newBuilder(URI.create(base + "/health")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(health.statusCode()).isEqualTo(503);

                HttpResponse<String> read = client.send(
                        HttpRequest.newBuilder(URI.create(base + "/read/1")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(read.statusCode()).isEqualTo(503);

                HttpResponse<String> append = client.send(
                        HttpRequest.newBuilder(URI.create(base + "/append"))
                                .POST(HttpRequest.BodyPublishers.ofString("data"))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(append.statusCode()).isEqualTo(503);
            }
        }
    }

    @Test
    void servesHealthStatusAppendAndReadEndpointsAcrossLiveThreeNodeCluster() throws Exception {
        List<String> nodeIds = List.of("n1", "n2", "n3");
        Map<String, AtomicReference<RaftRpcHandler>> delegates = new HashMap<>();
        Map<String, GrpcRaftServer> grpcServers = new HashMap<>();
        Map<String, PeerAddress> addresses = new HashMap<>();
        Map<String, RaftNode> nodes = new HashMap<>();
        Map<String, LogBroker> brokers = new HashMap<>();
        Map<String, RaftHttpServer> httpServers = new HashMap<>();

        try {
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
                grpcServers.put(id, server);
                addresses.put(id, new PeerAddress(id, "127.0.0.1", server.port()));
            }

            for (String id : nodeIds) {
                List<String> peerIds = nodeIds.stream().filter(p -> !p.equals(id)).toList();
                Map<String, PeerAddress> peerMap = new HashMap<>();
                for (String peerId : peerIds) {
                    peerMap.put(peerId, addresses.get(peerId));
                }
                RaftConfig cfg = new RaftConfig(
                        id, peerIds, Duration.ofMillis(80), Duration.ofMillis(160), Duration.ofMillis(25));
                RaftNode node = new RaftNode(
                        cfg,
                        SegmentedWal.open(tempDir.resolve(id + "/wal")),
                        FileRaftStateStore.open(tempDir.resolve(id + "/raft-state.bin")),
                        new GrpcRaftTransport(peerMap, Duration.ofMillis(400)),
                        entry -> {});
                delegates.get(id).set(node);
                LogBroker broker = new LogBroker(node);
                RaftHttpServer http = RaftHttpServer.start(0, node, broker);
                nodes.put(id, node);
                brokers.put(id, broker);
                httpServers.put(id, http);
            }

            nodes.values().forEach(RaftNode::start);
            String leaderId = awaitLeader(nodes, Duration.ofSeconds(5));
            String followerId = nodeIds.stream().filter(id -> !id.equals(leaderId)).findFirst().orElseThrow();

            HttpClient client = HttpClient.newHttpClient();
            String leaderBase = "http://127.0.0.1:" + httpServers.get(leaderId).port();
            String followerBase = "http://127.0.0.1:" + httpServers.get(followerId).port();

            // Health & status endpoints
            HttpResponse<String> health = client.send(
                    HttpRequest.newBuilder(URI.create(leaderBase + "/health")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(health.statusCode()).isEqualTo(200);
            assertThat(health.body()).contains("\"status\":\"UP\"").contains("\"role\":\"LEADER\"");

            HttpResponse<String> status = client.send(
                    HttpRequest.newBuilder(URI.create(leaderBase + "/status")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(status.statusCode()).isEqualTo(200);
            assertThat(status.body()).contains("\"nodeId\":\"" + leaderId + "\"");

            // POST /append on leader commits and returns committed offset (>= 2 after leader no-op)
            HttpResponse<String> appendResp = client.send(
                    HttpRequest.newBuilder(URI.create(leaderBase + "/append"))
                            .POST(HttpRequest.BodyPublishers.ofString("hello-http-raft"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(appendResp.statusCode()).isEqualTo(200);
            assertThat(appendResp.body()).matches("\\{\"offset\":\\d+\\}");
            String committedOffset = appendResp.body().replaceAll("\\D+", "");
            assertThat(Long.parseLong(committedOffset)).isGreaterThanOrEqualTo(2L);

            // POST /append on follower returns 503 with X-Raft-Leader hint
            HttpResponse<String> followerAppend = client.send(
                    HttpRequest.newBuilder(URI.create(followerBase + "/append"))
                            .POST(HttpRequest.BodyPublishers.ofString("should-redirect"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(followerAppend.statusCode()).isEqualTo(503);
            assertThat(followerAppend.headers().firstValue("X-Raft-Leader")).contains(leaderId);

            // GET /read/<offset> returns exact bytes + headers
            HttpResponse<byte[]> readOk = client.send(
                    HttpRequest.newBuilder(URI.create(leaderBase + "/read/" + committedOffset)).GET().build(),
                    HttpResponse.BodyHandlers.ofByteArray());
            assertThat(readOk.statusCode()).isEqualTo(200);
            assertThat(new String(readOk.body(), StandardCharsets.UTF_8)).isEqualTo("hello-http-raft");
            assertThat(readOk.headers().firstValue("X-Raft-Index")).contains(committedOffset);

            // GET /read/<offset>?consistency=linearizable succeeds on leader and returns 503 on follower
            HttpResponse<byte[]> linearReadOk = client.send(
                    HttpRequest.newBuilder(
                            URI.create(leaderBase + "/read/" + committedOffset + "?consistency=linearizable"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofByteArray());
            assertThat(linearReadOk.statusCode()).isEqualTo(200);
            assertThat(new String(linearReadOk.body(), StandardCharsets.UTF_8)).isEqualTo("hello-http-raft");

            HttpResponse<String> followerLinearRead = client.send(
                    HttpRequest.newBuilder(
                            URI.create(followerBase + "/read/" + committedOffset + "?consistency=linearizable"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(followerLinearRead.statusCode()).isEqualTo(503);
            assertThat(followerLinearRead.headers().firstValue("X-Raft-Leader")).contains(leaderId);

            // Missing offset -> 404; invalid offset -> 400
            HttpResponse<String> notFound = client.send(
                    HttpRequest.newBuilder(URI.create(leaderBase + "/read/999")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(notFound.statusCode()).isEqualTo(404);

            HttpResponse<String> badOffset = client.send(
                    HttpRequest.newBuilder(URI.create(leaderBase + "/read/not-a-number")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(badOffset.statusCode()).isEqualTo(400);
        } finally {
            for (RaftHttpServer http : httpServers.values()) {
                http.close();
            }
            for (LogBroker broker : brokers.values()) {
                broker.close();
            }
            for (GrpcRaftServer grpc : grpcServers.values()) {
                grpc.close();
            }
            for (RaftNode node : nodes.values()) {
                node.close();
            }
        }
    }

    private static String awaitLeader(Map<String, RaftNode> nodes, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            for (Map.Entry<String, RaftNode> entry : nodes.entrySet()) {
                if (entry.getValue().role() == RaftRole.LEADER) {
                    return entry.getKey();
                }
            }
            Thread.sleep(15);
        }
        throw new AssertionError("No leader elected within " + timeout);
    }
}
