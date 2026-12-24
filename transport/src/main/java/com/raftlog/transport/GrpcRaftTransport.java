package com.raftlog.transport;

import com.google.protobuf.ByteString;
import com.raftlog.raft.AppendEntriesRequest;
import com.raftlog.raft.AppendEntriesResponse;
import com.raftlog.raft.InstallSnapshotRequest;
import com.raftlog.raft.InstallSnapshotResponse;
import com.raftlog.raft.PeerAddress;
import com.raftlog.raft.RaftTransport;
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
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Non-blocking gRPC + Protobuf implementation of {@link RaftTransport}.
 */
public final class GrpcRaftTransport implements RaftTransport {

    private static final int MAX_INBOUND_MESSAGE_BYTES = 32 * 1024 * 1024;

    private final Map<String, PeerChannel> peerChannels;
    private final long rpcTimeoutMillis;
    private volatile boolean closed;

    public GrpcRaftTransport(Map<String, PeerAddress> peers, Duration rpcTimeout) {
        Objects.requireNonNull(peers, "peers must not be null");
        Objects.requireNonNull(rpcTimeout, "rpcTimeout must not be null");
        if (rpcTimeout.isZero() || rpcTimeout.isNegative()) {
            throw new IllegalArgumentException("rpcTimeout must be > 0");
        }
        this.rpcTimeoutMillis = rpcTimeout.toMillis();

        Map<String, PeerChannel> channels = new HashMap<>(peers.size());
        for (Map.Entry<String, PeerAddress> entry : peers.entrySet()) {
            String peerId = Objects.requireNonNull(entry.getKey(), "peerId must not be null");
            PeerAddress addr = Objects.requireNonNull(entry.getValue(), "peerAddress must not be null");
            ManagedChannel channel = ManagedChannelBuilder.forAddress(addr.host(), addr.port())
                    .usePlaintext()
                    .maxInboundMessageSize(MAX_INBOUND_MESSAGE_BYTES)
                    .build();
            RaftServiceGrpc.RaftServiceStub stub = RaftServiceGrpc.newStub(channel);
            channels.put(peerId, new PeerChannel(channel, stub));
        }
        this.peerChannels = Map.copyOf(channels);
    }

    @Override
    public CompletableFuture<RequestVoteResponse> sendRequestVote(
            String peerId, RequestVoteRequest request) {
        Objects.requireNonNull(peerId, "peerId must not be null");
        Objects.requireNonNull(request, "request must not be null");
        if (closed) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("GrpcRaftTransport is closed"));
        }

        PeerChannel peer = peerChannels.get(peerId);
        if (peer == null) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("Unknown peer: " + peerId));
        }

        RequestVoteRpcRequest rpcReq = RequestVoteRpcRequest.newBuilder()
                .setTerm(request.term())
                .setCandidateId(request.candidateId())
                .setLastLogIndex(request.lastLogIndex())
                .setLastLogTerm(request.lastLogTerm())
                .build();

        CompletableFuture<RequestVoteResponse> future = new CompletableFuture<>();
        peer.stub()
                .withDeadlineAfter(rpcTimeoutMillis, TimeUnit.MILLISECONDS)
                .requestVote(rpcReq, new StreamObserver<>() {
                    @Override
                    public void onNext(RequestVoteRpcResponse value) {
                        future.complete(new RequestVoteResponse(value.getTerm(), value.getVoteGranted()));
                    }

                    @Override
                    public void onError(Throwable t) {
                        future.completeExceptionally(t);
                    }

                    @Override
                    public void onCompleted() {
                        if (!future.isDone()) {
                            future.completeExceptionally(
                                    new IllegalStateException("RequestVote RPC completed without response"));
                        }
                    }
                });
        return future;
    }

    @Override
    public CompletableFuture<AppendEntriesResponse> sendAppendEntries(
            String peerId, AppendEntriesRequest request) {
        Objects.requireNonNull(peerId, "peerId must not be null");
        Objects.requireNonNull(request, "request must not be null");
        if (closed) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("GrpcRaftTransport is closed"));
        }

        PeerChannel peer = peerChannels.get(peerId);
        if (peer == null) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("Unknown peer: " + peerId));
        }

        AppendEntriesRpcRequest.Builder builder = AppendEntriesRpcRequest.newBuilder()
                .setTerm(request.term())
                .setLeaderId(request.leaderId())
                .setPrevLogIndex(request.prevLogIndex())
                .setPrevLogTerm(request.prevLogTerm())
                .setLeaderCommit(request.leaderCommit());
        for (LogEntry entry : request.entries()) {
            builder.addEntries(LogEntryProto.newBuilder()
                    .setTerm(entry.term())
                    .setIndex(entry.index())
                    .setPayload(ByteString.copyFrom(entry.payload()))
                    .build());
        }

        CompletableFuture<AppendEntriesResponse> future = new CompletableFuture<>();
        peer.stub()
                .withDeadlineAfter(rpcTimeoutMillis, TimeUnit.MILLISECONDS)
                .appendEntries(builder.build(), new StreamObserver<>() {
                    @Override
                    public void onNext(AppendEntriesRpcResponse value) {
                        future.complete(new AppendEntriesResponse(
                                value.getTerm(), value.getSuccess(), value.getMatchIndex()));
                    }

                    @Override
                    public void onError(Throwable t) {
                        future.completeExceptionally(t);
                    }

                    @Override
                    public void onCompleted() {
                        if (!future.isDone()) {
                            future.completeExceptionally(
                                    new IllegalStateException("AppendEntries RPC completed without response"));
                        }
                    }
                });
        return future;
    }

    @Override
    public CompletableFuture<InstallSnapshotResponse> sendInstallSnapshot(
            String peerId, InstallSnapshotRequest request) {
        Objects.requireNonNull(peerId, "peerId must not be null");
        Objects.requireNonNull(request, "request must not be null");
        if (closed) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("GrpcRaftTransport is closed"));
        }

        PeerChannel peer = peerChannels.get(peerId);
        if (peer == null) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("Unknown peer: " + peerId));
        }

        InstallSnapshotRpcRequest rpcReq = InstallSnapshotRpcRequest.newBuilder()
                .setTerm(request.term())
                .setLeaderId(request.leaderId())
                .setLastIncludedIndex(request.lastIncludedIndex())
                .setLastIncludedTerm(request.lastIncludedTerm())
                .setData(ByteString.copyFrom(request.data()))
                .build();

        CompletableFuture<InstallSnapshotResponse> future = new CompletableFuture<>();
        peer.stub()
                .withDeadlineAfter(rpcTimeoutMillis, TimeUnit.MILLISECONDS)
                .installSnapshot(rpcReq, new StreamObserver<>() {
                    @Override
                    public void onNext(InstallSnapshotRpcResponse value) {
                        future.complete(new InstallSnapshotResponse(value.getTerm(), value.getAccepted()));
                    }

                    @Override
                    public void onError(Throwable t) {
                        future.completeExceptionally(t);
                    }

                    @Override
                    public void onCompleted() {
                        if (!future.isDone()) {
                            future.completeExceptionally(
                                    new IllegalStateException("InstallSnapshot RPC completed without response"));
                        }
                    }
                });
        return future;
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        for (PeerChannel peer : peerChannels.values()) {
            peer.channel().shutdown();
        }
        for (PeerChannel peer : peerChannels.values()) {
            try {
                if (!peer.channel().awaitTermination(2, TimeUnit.SECONDS)) {
                    peer.channel().shutdownNow();
                }
            } catch (InterruptedException e) {
                peer.channel().shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }

    private record PeerChannel(ManagedChannel channel, RaftServiceGrpc.RaftServiceStub stub) {
    }
}
