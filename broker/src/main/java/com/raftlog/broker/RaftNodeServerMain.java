package com.raftlog.broker;

import com.raftlog.raft.AppendEntriesRequest;
import com.raftlog.raft.AppendEntriesResponse;
import com.raftlog.raft.FileRaftStateStore;
import com.raftlog.raft.FileSnapshotStore;
import com.raftlog.raft.InstallSnapshotRequest;
import com.raftlog.raft.InstallSnapshotResponse;
import com.raftlog.raft.PeerAddress;
import com.raftlog.raft.RaftConfig;
import com.raftlog.raft.RaftNode;
import com.raftlog.raft.RaftRpcHandler;
import com.raftlog.raft.RequestVoteRequest;
import com.raftlog.raft.RequestVoteResponse;
import com.raftlog.raft.Snapshot;
import com.raftlog.storage.SegmentedWal;
import com.raftlog.transport.GrpcRaftServer;
import com.raftlog.transport.GrpcRaftTransport;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runnable entrypoint for a Raft Log Engine cluster node (gRPC peer transport + HTTP client API).
 *
 * <p>Configured via environment variables:
 * <ul>
 *   <li>{@code NODE_ID} — unique node identifier (default {@code node-1})</li>
 *   <li>{@code RAFT_PORT} — TCP port for peer gRPC traffic (default {@code 7001})</li>
 *   <li>{@code HTTP_PORT} — TCP port for client HTTP API (default {@code 8080})</li>
 *   <li>{@code DATA_DIR} — persistent directory for WAL, Raft hard-state, and snapshots (default {@code /data})</li>
 *   <li>{@code PEERS} — comma-separated {@code id=host:port} peer list (e.g., {@code node-2=node-2:7001,node-3=node-3:7001})</li>
 * </ul>
 */
public final class RaftNodeServerMain {

    private RaftNodeServerMain() {
    }

    public static void main(String[] args) throws Exception {
        String nodeId = env("NODE_ID", "node-1");
        int raftPort = Integer.parseInt(env("RAFT_PORT", "7001"));
        int httpPort = Integer.parseInt(env("HTTP_PORT", "8080"));
        Path dataDir = Path.of(env("DATA_DIR", "/data"));
        Map<String, PeerAddress> peers = parsePeers(env("PEERS", ""));
        long electionMinMs = Long.parseLong(env("ELECTION_TIMEOUT_MIN_MS", "300"));
        long electionMaxMs = Long.parseLong(env("ELECTION_TIMEOUT_MAX_MS", "600"));
        long heartbeatMs = Long.parseLong(env("HEARTBEAT_INTERVAL_MS", "100"));

        RunningNode running = startNode(
                nodeId, raftPort, httpPort, dataDir, peers, electionMinMs, electionMaxMs, heartbeatMs);

        System.out.printf(
                "Raft node %s started (gRPC=%d, HTTP=%d, dataDir=%s, peers=%s)%n",
                nodeId, running.grpcServer().port(), running.httpServer().port(), dataDir, List.copyOf(peers.keySet()));

        CountDownLatch shutdownLatch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            running.close();
            shutdownLatch.countDown();
        }, "raft-shutdown"));

        shutdownLatch.await();
    }

    /**
     * Starts a complete node stack (gRPC peer server, WAL/state/snapshot stores, {@link RaftNode},
     * {@link LogBroker}, and {@link RaftHttpServer}), closing every already-initialized resource if
     * any step fails so no Netty/scheduler threads or WAL locks are leaked.
     */
    static RunningNode startNode(
            String nodeId,
            int raftPort,
            int httpPort,
            Path dataDir,
            Map<String, PeerAddress> peers,
            long electionMinMs,
            long electionMaxMs,
            long heartbeatMs) throws IOException {
        GrpcRaftServer grpcServer = null;
        FileSnapshotStore snapshotStore = null;
        SegmentedWal wal = null;
        FileRaftStateStore stateStore = null;
        GrpcRaftTransport transport = null;
        RaftNode raftNode = null;
        LogBroker broker = null;
        RaftHttpServer httpServer = null;

        try {
            AtomicReference<RaftRpcHandler> rpcDelegate = new AtomicReference<>();
            grpcServer = GrpcRaftServer.start(raftPort, new RaftRpcHandler() {
                @Override
                public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
                    RaftRpcHandler target = rpcDelegate.get();
                    return (target == null)
                            ? new RequestVoteResponse(0L, false)
                            : target.handleRequestVote(request);
                }

                @Override
                public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
                    RaftRpcHandler target = rpcDelegate.get();
                    return (target == null)
                            ? new AppendEntriesResponse(0L, false, 0L)
                            : target.handleAppendEntries(request);
                }

                @Override
                public InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest request) {
                    RaftRpcHandler target = rpcDelegate.get();
                    return (target == null)
                            ? new InstallSnapshotResponse(0L, false)
                            : target.handleInstallSnapshot(request);
                }
            });

            List<String> peerIds = List.copyOf(peers.keySet());
            RaftConfig config = new RaftConfig(
                    nodeId,
                    peerIds,
                    Duration.ofMillis(electionMinMs),
                    Duration.ofMillis(electionMaxMs),
                    Duration.ofMillis(heartbeatMs));

            snapshotStore = FileSnapshotStore.open(dataDir.resolve("snapshot.bin"));
            wal = openWalForNode(dataDir, snapshotStore);
            stateStore = FileRaftStateStore.open(dataDir.resolve("raft-state.bin"));
            transport = new GrpcRaftTransport(peers, Duration.ofMillis(500));
            raftNode = new RaftNode(config, wal, stateStore, snapshotStore, transport, entry -> {});
            rpcDelegate.set(raftNode);

            broker = new LogBroker(raftNode);
            httpServer = RaftHttpServer.start(httpPort, raftNode, broker);
            raftNode.start();
            return new RunningNode(grpcServer, raftNode, broker, httpServer);
        } catch (IOException | RuntimeException e) {
            closeQuietly(httpServer, e);
            closeQuietly(broker, e);
            closeQuietly(grpcServer, e);
            if (raftNode != null) {
                closeQuietly(raftNode, e);
            } else {
                closeQuietly(transport, e);
                closeQuietly(stateStore, e);
                closeQuietly(wal, e);
                closeQuietly(snapshotStore, e);
            }
            throw e;
        }
    }

    private static void closeQuietly(AutoCloseable resource, Throwable primary) {
        if (resource == null) {
            return;
        }
        try {
            resource.close();
        } catch (Exception suppressed) {
            if (primary != null) {
                primary.addSuppressed(suppressed);
            }
        }
    }

    record RunningNode(
            GrpcRaftServer grpcServer,
            RaftNode raftNode,
            LogBroker broker,
            RaftHttpServer httpServer) implements AutoCloseable {

        @Override
        public void close() {
            closeQuietly(httpServer, null);
            closeQuietly(broker, null);
            closeQuietly(grpcServer, null);
            closeQuietly(raftNode, null);
        }
    }

    /**
     * Loads any persisted snapshot boundary first so restarting a node after WAL prefix compaction
     * succeeds without failing the missing-prefix check.
     */
    static SegmentedWal openWalForNode(Path dataDir, FileSnapshotStore snapshotStore) throws IOException {
        long snapshotIndex = snapshotStore.load()
                .map(Snapshot::lastIncludedIndex)
                .orElse(0L);
        return SegmentedWal.openWithSnapshotIndex(
                dataDir.resolve("wal"),
                SegmentedWal.DEFAULT_MAX_SEGMENT_SIZE_BYTES,
                true,
                snapshotIndex);
    }

    /**
     * Parses a comma-separated peer specification such as {@code node-2=node-2:7001,node-3=node-3:7001}.
     */
    static Map<String, PeerAddress> parsePeers(String spec) {
        Map<String, PeerAddress> peers = new LinkedHashMap<>();
        if (spec == null || spec.isBlank()) {
            return peers;
        }
        for (String rawEntry : spec.split(",")) {
            String trimmed = rawEntry.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int eq = trimmed.indexOf('=');
            int colon = trimmed.lastIndexOf(':');
            if (eq <= 0 || colon <= eq + 1 || colon == trimmed.length() - 1) {
                throw new IllegalArgumentException(
                        "Invalid peer entry (expected id=host:port): " + trimmed);
            }
            String id = trimmed.substring(0, eq).trim();
            String host = trimmed.substring(eq + 1, colon).trim();
            int port = Integer.parseInt(trimmed.substring(colon + 1).trim());
            peers.put(id, new PeerAddress(id, host, port));
        }
        return peers;
    }

    private static String env(String key, String defaultValue) {
        String val = System.getenv(key);
        return (val == null || val.isBlank()) ? defaultValue : val.trim();
    }
}
