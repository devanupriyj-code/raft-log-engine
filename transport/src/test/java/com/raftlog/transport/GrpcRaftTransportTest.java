package com.raftlog.transport;

import com.raftlog.raft.AppendEntriesRequest;
import com.raftlog.raft.AppendEntriesResponse;
import com.raftlog.raft.PeerAddress;
import com.raftlog.raft.RaftRpcHandler;
import com.raftlog.raft.RequestVoteRequest;
import com.raftlog.raft.RequestVoteResponse;
import com.raftlog.storage.LogEntry;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration tests for the gRPC + Protobuf Raft transport layer.
 */
class GrpcRaftTransportTest {

    @Test
    void roundTripsRequestVoteAndAppendEntriesOverLoopbackGrpc() throws Exception {
        AtomicReference<RequestVoteRequest> receivedVote = new AtomicReference<>();
        AtomicReference<AppendEntriesRequest> receivedAppend = new AtomicReference<>();

        RaftRpcHandler handler = new RaftRpcHandler() {
            @Override
            public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
                receivedVote.set(request);
                return new RequestVoteResponse(request.term(), true);
            }

            @Override
            public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
                receivedAppend.set(request);
                long lastIndex = request.entries().isEmpty()
                        ? request.prevLogIndex()
                        : request.entries().getLast().index();
                return new AppendEntriesResponse(request.term(), true, lastIndex);
            }
        };

        try (GrpcRaftServer server = GrpcRaftServer.start(0, handler);
             GrpcRaftTransport transport = new GrpcRaftTransport(
                     Map.of("n2", new PeerAddress("n2", "127.0.0.1", server.port())),
                     Duration.ofSeconds(2))) {

            RequestVoteRequest voteReq = new RequestVoteRequest(4L, "n1", 12L, 3L);
            RequestVoteResponse voteResp = transport.sendRequestVote("n2", voteReq).get();
            assertThat(voteResp).isEqualTo(new RequestVoteResponse(4L, true));
            assertThat(receivedVote.get()).isEqualTo(voteReq);

            // Include empty payload (no-op) and full binary payload
            byte[] binary = new byte[256];
            for (int i = 0; i < 256; i++) {
                binary[i] = (byte) i;
            }
            List<LogEntry> entries = List.of(
                    new LogEntry(4L, 13L, new byte[0]),
                    new LogEntry(4L, 14L, "set key=val".getBytes(StandardCharsets.UTF_8)),
                    new LogEntry(4L, 15L, binary)
            );
            AppendEntriesRequest appendReq = new AppendEntriesRequest(4L, "n1", 12L, 3L, entries, 12L);
            AppendEntriesResponse appendResp = transport.sendAppendEntries("n2", appendReq).get();

            assertThat(appendResp).isEqualTo(new AppendEntriesResponse(4L, true, 15L));
            assertThat(receivedAppend.get()).isEqualTo(appendReq);
        }
    }

    @Test
    void failsFastWhenPeerIsUnreachableOrUnknown() throws Exception {
        // Reserve and close an ephemeral port to obtain an unreachable address
        int closedPort;
        try (GrpcRaftServer tempServer = GrpcRaftServer.start(0, noopHandler())) {
            closedPort = tempServer.port();
        }

        try (GrpcRaftTransport transport = new GrpcRaftTransport(
                Map.of("dead", new PeerAddress("dead", "127.0.0.1", closedPort)),
                Duration.ofMillis(500))) {

            assertThatThrownBy(() -> transport
                    .sendRequestVote("dead", new RequestVoteRequest(1L, "n1", 0L, 0L))
                    .get())
                    .isInstanceOf(ExecutionException.class);

            assertThatThrownBy(() -> transport
                    .sendAppendEntries("unknown-peer",
                            new AppendEntriesRequest(1L, "n1", 0L, 0L, List.of(), 0L))
                    .get())
                    .isInstanceOf(ExecutionException.class);
        }
    }

    private static RaftRpcHandler noopHandler() {
        return new RaftRpcHandler() {
            @Override
            public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
                return new RequestVoteResponse(request.term(), false);
            }

            @Override
            public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
                return new AppendEntriesResponse(request.term(), false, 0L);
            }
        };
    }
}
