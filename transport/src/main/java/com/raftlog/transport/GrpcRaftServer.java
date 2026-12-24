package com.raftlog.transport;

import com.raftlog.raft.AppendEntriesRequest;
import com.raftlog.raft.AppendEntriesResponse;
import com.raftlog.raft.InstallSnapshotRequest;
import com.raftlog.raft.InstallSnapshotResponse;
import com.raftlog.raft.RaftRpcHandler;
import com.raftlog.raft.RequestVoteRequest;
import com.raftlog.raft.RequestVoteResponse;
import com.raftlog.storage.LogEntry;
import com.raftlog.transport.proto.AppendEntriesRpcRequest;
import com.raftlog.transport.proto.AppendEntriesRpcResponse;
import com.raftlog.transport.proto.InstallSnapshotRpcRequest;
import com.raftlog.transport.proto.InstallSnapshotRpcResponse;
import com.raftlog.transport.proto.LogEntryProto;
import com.raftlog.transport.proto.RaftServiceGrpc;
import com.raftlog.transport.proto.RequestVoteRpcRequest;
import com.raftlog.transport.proto.RequestVoteRpcResponse;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * gRPC server hosting the {@code RaftService} endpoint and dispatching RPCs to a
 * {@link RaftRpcHandler}.
 */
public final class GrpcRaftServer implements AutoCloseable {

    private static final int MAX_INBOUND_MESSAGE_BYTES = 32 * 1024 * 1024;

    private final Server server;
    private volatile boolean closed;

    private GrpcRaftServer(Server server) {
        this.server = server;
    }

    /**
     * Starts a gRPC Raft server bound to {@code port} (pass {@code 0} for an ephemeral port).
     */
    public static GrpcRaftServer start(int port, RaftRpcHandler handler) throws IOException {
        Objects.requireNonNull(handler, "handler must not be null");
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port must be in [0, 65535], got: " + port);
        }

        Server server = ServerBuilder.forPort(port)
                .maxInboundMessageSize(MAX_INBOUND_MESSAGE_BYTES)
                .addService(new RaftServiceImpl(handler))
                .build()
                .start();
        return new GrpcRaftServer(server);
    }

    /**
     * Returns the actual TCP port the server is listening on.
     */
    public int port() {
        return server.getPort();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        server.shutdown();
        try {
            if (!server.awaitTermination(2, TimeUnit.SECONDS)) {
                server.shutdownNow();
                server.awaitTermination(1, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            server.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static final class RaftServiceImpl extends RaftServiceGrpc.RaftServiceImplBase {

        private final RaftRpcHandler handler;

        private RaftServiceImpl(RaftRpcHandler handler) {
            this.handler = handler;
        }

        @Override
        public void requestVote(
                RequestVoteRpcRequest req,
                StreamObserver<RequestVoteRpcResponse> responseObserver) {
            try {
                RequestVoteRequest domainReq = new RequestVoteRequest(
                        req.getTerm(),
                        req.getCandidateId(),
                        req.getLastLogIndex(),
                        req.getLastLogTerm());
                RequestVoteResponse domainResp = handler.handleRequestVote(domainReq);
                RequestVoteRpcResponse rpcResp = RequestVoteRpcResponse.newBuilder()
                        .setTerm(domainResp.term())
                        .setVoteGranted(domainResp.voteGranted())
                        .build();
                responseObserver.onNext(rpcResp);
                responseObserver.onCompleted();
            } catch (RuntimeException e) {
                responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
            }
        }

        @Override
        public void appendEntries(
                AppendEntriesRpcRequest req,
                StreamObserver<AppendEntriesRpcResponse> responseObserver) {
            try {
                List<LogEntry> entries = new ArrayList<>(req.getEntriesCount());
                for (LogEntryProto protoEntry : req.getEntriesList()) {
                    entries.add(new LogEntry(
                            protoEntry.getTerm(),
                            protoEntry.getIndex(),
                            protoEntry.getPayload().toByteArray()));
                }
                AppendEntriesRequest domainReq = new AppendEntriesRequest(
                        req.getTerm(),
                        req.getLeaderId(),
                        req.getPrevLogIndex(),
                        req.getPrevLogTerm(),
                        entries,
                        req.getLeaderCommit());
                AppendEntriesResponse domainResp = handler.handleAppendEntries(domainReq);
                AppendEntriesRpcResponse rpcResp = AppendEntriesRpcResponse.newBuilder()
                        .setTerm(domainResp.term())
                        .setSuccess(domainResp.success())
                        .setMatchIndex(domainResp.matchIndex())
                        .build();
                responseObserver.onNext(rpcResp);
                responseObserver.onCompleted();
            } catch (RuntimeException e) {
                responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
            }
        }

        @Override
        public void installSnapshot(
                InstallSnapshotRpcRequest req,
                StreamObserver<InstallSnapshotRpcResponse> responseObserver) {
            try {
                InstallSnapshotRequest domainReq = new InstallSnapshotRequest(
                        req.getTerm(),
                        req.getLeaderId(),
                        req.getLastIncludedIndex(),
                        req.getLastIncludedTerm(),
                        req.getData().toByteArray());
                InstallSnapshotResponse domainResp = handler.handleInstallSnapshot(domainReq);
                InstallSnapshotRpcResponse rpcResp = InstallSnapshotRpcResponse.newBuilder()
                        .setTerm(domainResp.term())
                        .setAccepted(domainResp.accepted())
                        .build();
                responseObserver.onNext(rpcResp);
                responseObserver.onCompleted();
            } catch (RuntimeException e) {
                responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
            }
        }
    }
}
