package com.raftlog.raft;

import com.raftlog.storage.LogEntry;
import com.raftlog.storage.WriteAheadLog;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Core Raft consensus node implementing leader election, log replication, log conflict
 * truncation, Raft §5.4.2 commit safety, and ordered state machine application.
 *
 * <p>Supports both deterministic manual stepping ({@link #startElection()},
 * {@link #sendHeartbeats()}) for fast unit tests and scheduled background timers via
 * {@link #start()} for live multi-node clusters.
 */
public final class RaftNode implements RaftRpcHandler, AutoCloseable {

    private final RaftConfig config;
    private final WriteAheadLog wal;
    private final RaftStateStore stateStore;
    private final SnapshotStore snapshotStore;
    private final RaftTransport transport;
    private final StateMachine stateMachine;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition applyAvailable = lock.newCondition();
    private final ReentrantLock stateMachineLock = new ReentrantLock();

    // Persistent Raft hard-state (mirrors stateStore)
    private long currentTerm;
    private Optional<String> votedFor;

    // Latest installed/taken snapshot metadata and cached immutable payload
    private long snapshotLastIndex = 0L;
    private long snapshotLastTerm = 0L;
    private Snapshot latestSnapshot;

    // Volatile state on all servers
    private RaftRole role = RaftRole.FOLLOWER;
    private Optional<String> leaderId = Optional.empty();
    private long commitIndex = 0L;
    private long lastApplied = 0L;
    private long electionDeadlineNanos;
    private long nextHeartbeatNanos;

    // Volatile state on leaders
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private final Set<String> inFlightReplicationPeers = new HashSet<>();
    private final TreeMap<Long, CompletableFuture<Long>> pendingProposals = new TreeMap<>();
    private final TreeMap<Long, List<CompletableFuture<Long>>> pendingReadIndexes = new TreeMap<>();
    private long leaderNoOpIndex = 0L;

    private ScheduledExecutorService scheduler;
    private Thread applierThread;
    private boolean started;
    private boolean closed;

    public RaftNode(
            RaftConfig config,
            WriteAheadLog wal,
            RaftStateStore stateStore,
            RaftTransport transport,
            StateMachine stateMachine) throws IOException {
        this(config, wal, stateStore, null, transport, stateMachine);
    }

    public RaftNode(
            RaftConfig config,
            WriteAheadLog wal,
            RaftStateStore stateStore,
            SnapshotStore snapshotStore,
            RaftTransport transport,
            StateMachine stateMachine) throws IOException {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.wal = Objects.requireNonNull(wal, "wal must not be null");
        this.stateStore = Objects.requireNonNull(stateStore, "stateStore must not be null");
        this.snapshotStore = snapshotStore;
        this.transport = Objects.requireNonNull(transport, "transport must not be null");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine must not be null");

        RaftState persisted = stateStore.load();
        this.currentTerm = persisted.currentTerm();
        this.votedFor = persisted.votedFor();

        if (snapshotStore != null) {
            Optional<Snapshot> persistedSnapshot = snapshotStore.load();
            if (persistedSnapshot.isPresent()) {
                Snapshot snap = persistedSnapshot.get();
                this.latestSnapshot = snap;
                this.snapshotLastIndex = snap.lastIncludedIndex();
                this.snapshotLastTerm = snap.lastIncludedTerm();
                this.commitIndex = snap.lastIncludedIndex();
                this.lastApplied = snap.lastIncludedIndex();
                if (stateMachine instanceof SnapshotStateMachine ssm) {
                    ssm.restoreSnapshot(snap.data());
                }
            }
        }
        resetElectionDeadlineLocked();
    }

    /**
     * Starts background election timeout and leader heartbeat timers for live cluster execution.
     */
    public void start() {
        lock.lock();
        try {
            ensureOpen();
            if (started) {
                return;
            }
            started = true;
            resetElectionDeadlineLocked();
            applierThread = new Thread(this::applierLoop, "raft-applier-" + config.nodeId());
            applierThread.setDaemon(true);
            applierThread.start();
            if (lastApplied < commitIndex) {
                applyAvailable.signal();
            }
            long tickMillis = Math.max(5L, Math.min(20L, config.heartbeatInterval().toMillis() / 2));
            scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "raft-timer-" + config.nodeId());
                t.setDaemon(true);
                return t;
            });
            scheduler.scheduleAtFixedRate(this::onTimerTick, tickMillis, tickMillis, TimeUnit.MILLISECONDS);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Transitions this node to {@link RaftRole#CANDIDATE}, increments its term, votes for itself,
     * persists state, and sends {@code RequestVote} RPCs to all peers.
     */
    public void startElection() {
        RequestVoteRequest voteRequest = null;
        long electionTerm = 0L;
        List<String> peers = null;
        boolean applySynchronously = false;
        boolean becameSingleNodeLeader = false;

        lock.lock();
        try {
            ensureOpen();
            currentTerm++;
            role = RaftRole.CANDIDATE;
            votedFor = Optional.of(config.nodeId());
            leaderId = Optional.empty();
            failPendingProposalsLocked();
            persistStateLocked();
            resetElectionDeadlineLocked();

            if (config.quorumSize() == 1) {
                applySynchronously = becomeLeaderLocked();
                becameSingleNodeLeader = true;
            } else {
                electionTerm = currentTerm;
                voteRequest = new RequestVoteRequest(
                        electionTerm,
                        config.nodeId(),
                        lastLogIndexLocked(),
                        lastLogTermLocked());
                peers = config.peerIds();
            }
        } finally {
            lock.unlock();
        }

        if (becameSingleNodeLeader) {
            if (applySynchronously) {
                drainCommittedToStateMachine();
            }
            return;
        }

        final long finalElectionTerm = electionTerm;
        final RequestVoteRequest finalVoteRequest = voteRequest;
        AtomicInteger votesGranted = new AtomicInteger(1); // self-vote
        for (String peerId : peers) {
            transport.sendRequestVote(peerId, finalVoteRequest).whenComplete((response, error) -> {
                if (error != null || response == null) {
                    return;
                }
                handleRequestVoteResponse(finalElectionTerm, response, votesGranted);
            });
        }
    }

    /**
     * If this node is currently the leader, sends {@code AppendEntries} or {@code InstallSnapshot}
     * RPCs to all peers. No-op if not leader.
     */
    public void sendHeartbeats() {
        record OutboundAppend(String peerId, AppendEntriesRequest request, long sentTerm) {
        }
        record OutboundSnapshot(String peerId, Snapshot snapshot, long sentTerm) {
        }

        List<OutboundAppend> outboundAppends;
        List<OutboundSnapshot> outboundSnapshots;
        lock.lock();
        try {
            ensureOpen();
            if (role != RaftRole.LEADER) {
                return;
            }
            nextHeartbeatNanos = System.nanoTime() + config.heartbeatInterval().toNanos();
            outboundAppends = new ArrayList<>(config.peerIds().size());
            outboundSnapshots = new ArrayList<>();
            long lastLogIdx = lastLogIndexLocked();

            for (String peerId : config.peerIds()) {
                if (!inFlightReplicationPeers.add(peerId)) {
                    continue;
                }
                long peerNext = nextIndex.getOrDefault(peerId, lastLogIdx + 1);

                // If the peer needs entries already compacted into our snapshot, ship InstallSnapshot.
                // Capture only the cached immutable Snapshot reference under the lock; build the RPC
                // payload (and any fallback disk load) outside RaftNode.lock.
                if (snapshotLastIndex > 0 && peerNext <= snapshotLastIndex && snapshotStore != null) {
                    outboundSnapshots.add(new OutboundSnapshot(peerId, latestSnapshot, currentTerm));
                    continue;
                }

                long prevLogIndex = peerNext - 1;
                long prevLogTerm = readTermAtLocked(prevLogIndex);
                List<LogEntry> entries = readCappedEntriesLocked(peerNext, lastLogIdx);
                AppendEntriesRequest request = new AppendEntriesRequest(
                        currentTerm,
                        config.nodeId(),
                        prevLogIndex,
                        prevLogTerm,
                        entries,
                        commitIndex);
                outboundAppends.add(new OutboundAppend(peerId, request, currentTerm));
            }
        } finally {
            lock.unlock();
        }

        for (OutboundSnapshot call : outboundSnapshots) {
            try {
                Snapshot snap = (call.snapshot() != null)
                        ? call.snapshot()
                        : loadSnapshotUnchecked().orElseThrow(() ->
                                new IllegalStateException("Snapshot metadata set without persisted snapshot"));
                InstallSnapshotRequest snapReq = new InstallSnapshotRequest(
                        call.sentTerm(),
                        config.nodeId(),
                        snap.lastIncludedIndex(),
                        snap.lastIncludedTerm(),
                        snap.data());
                transport.sendInstallSnapshot(call.peerId(), snapReq)
                        .whenComplete((response, error) -> {
                            clearInFlightPeer(call.peerId());
                            if (error != null || response == null) {
                                return;
                            }
                            handleInstallSnapshotResponse(
                                    call.peerId(),
                                    call.sentTerm(),
                                    snapReq.lastIncludedIndex(),
                                    response);
                        });
            } catch (RuntimeException e) {
                clearInFlightPeer(call.peerId());
                throw e;
            }
        }

        for (OutboundAppend call : outboundAppends) {
            try {
                transport.sendAppendEntries(call.peerId(), call.request())
                        .whenComplete((response, error) -> {
                            clearInFlightPeer(call.peerId());
                            if (error != null || response == null) {
                                return;
                            }
                            handleAppendEntriesResponse(call.peerId(), call.sentTerm(), response);
                        });
            } catch (RuntimeException e) {
                clearInFlightPeer(call.peerId());
                throw e;
            }
        }
    }

    /**
     * Takes a point-in-time snapshot of the state machine at {@code lastApplied}, persists it to
     * {@link SnapshotStore}, and compacts the WAL prefix up to {@code lastApplied}.
     */
    public Snapshot takeSnapshot() throws IOException {
        stateMachineLock.lock();
        try {
            lock.lock();
            try {
                ensureOpen();
                if (snapshotStore == null || !(stateMachine instanceof SnapshotStateMachine ssm)) {
                    throw new UnsupportedOperationException(
                            "Snapshotting requires a SnapshotStore and SnapshotStateMachine");
                }
                if (lastApplied == 0) {
                    throw new IllegalStateException("Cannot take snapshot before any entry is applied");
                }
                if (lastApplied <= snapshotLastIndex) {
                    if (latestSnapshot != null) {
                        return latestSnapshot;
                    }
                    return snapshotStore.load().orElseThrow(() ->
                            new IllegalStateException("Snapshot metadata exists without persisted snapshot"));
                }

                long snapIndex = lastApplied;
                long snapTerm = readTermAtLocked(snapIndex);
                byte[] data = ssm.takeSnapshot();
                Snapshot snapshot = new Snapshot(snapIndex, snapTerm, data);

                // Persist snapshot durably BEFORE compacting the WAL prefix
                snapshotStore.save(snapshot);
                latestSnapshot = snapshot;
                snapshotLastIndex = snapIndex;
                snapshotLastTerm = snapTerm;

                long walFirst = wal.firstIndex();
                long walLast = wal.lastIndex();
                if (walFirst > 0 && snapIndex >= walFirst && snapIndex <= walLast) {
                    wal.truncatePrefix(snapIndex);
                }
                return snapshot;
            } finally {
                lock.unlock();
            }
        } finally {
            stateMachineLock.unlock();
        }
    }

    /**
     * Proposes a new client command to the Raft cluster.
     *
     * @param payload opaque command bytes
     * @return a future completing with the 1-based committed log index once replicated to a
     *         quorum, or failing with {@link NotLeaderException} if this node is not the leader
     */
    public CompletableFuture<Long> propose(byte[] payload) {
        Objects.requireNonNull(payload, "payload must not be null");

        CompletableFuture<Long> future;
        ScheduledExecutorService immediateExecutor = null;
        boolean applySynchronously = false;
        lock.lock();
        try {
            if (closed) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("RaftNode is closed: " + config.nodeId()));
            }
            if (role != RaftRole.LEADER) {
                return CompletableFuture.failedFuture(new NotLeaderException(leaderId));
            }

            long nextLogIndex = lastLogIndexLocked() + 1;
            LogEntry entry = new LogEntry(currentTerm, nextLogIndex, payload);
            try {
                wal.append(entry);
            } catch (IOException e) {
                return CompletableFuture.failedFuture(e);
            }

            future = new CompletableFuture<>();
            pendingProposals.put(nextLogIndex, future);

            if (config.quorumSize() == 1) {
                applySynchronously = advanceCommitIndexLocked();
            } else if (started && scheduler != null && !scheduler.isShutdown()) {
                immediateExecutor = scheduler;
            }
        } finally {
            lock.unlock();
        }

        if (applySynchronously) {
            drainCommittedToStateMachine();
        }
        if (immediateExecutor != null) {
            triggerImmediateReplication(immediateExecutor);
        }
        return future;
    }

    @Override
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        Objects.requireNonNull(request, "request must not be null");

        lock.lock();
        try {
            ensureOpen();
            if (request.term() < currentTerm) {
                return new RequestVoteResponse(currentTerm, false);
            }

            if (request.term() > currentTerm) {
                stepDownToFollowerLocked(request.term(), Optional.empty());
            }

            boolean canVote = votedFor.isEmpty() || votedFor.get().equals(request.candidateId());
            boolean logUpToDate = isCandidateLogUpToDateLocked(
                    request.lastLogTerm(), request.lastLogIndex());

            if (canVote && logUpToDate) {
                votedFor = Optional.of(request.candidateId());
                persistStateLocked();
                resetElectionDeadlineLocked();
                return new RequestVoteResponse(currentTerm, true);
            }

            return new RequestVoteResponse(currentTerm, false);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        Objects.requireNonNull(request, "request must not be null");

        lock.lock();
        try {
            ensureOpen();
            if (request.term() < currentTerm) {
                return new AppendEntriesResponse(currentTerm, false, wal.lastIndex());
            }

            if (request.term() > currentTerm) {
                stepDownToFollowerLocked(request.term(), Optional.of(request.leaderId()));
            } else {
                if (role == RaftRole.CANDIDATE) {
                    role = RaftRole.FOLLOWER;
                }
                leaderId = Optional.of(request.leaderId());
            }
            resetElectionDeadlineLocked();

            // Log consistency check at prevLogIndex / prevLogTerm with Raft §5.3 fast conflict hints
            if (request.prevLogIndex() > 0) {
                if (request.prevLogIndex() < snapshotLastIndex) {
                    return new AppendEntriesResponse(
                            currentTerm, false, snapshotLastIndex, 0L, snapshotLastIndex + 1);
                } else if (request.prevLogIndex() == snapshotLastIndex) {
                    if (snapshotLastTerm != request.prevLogTerm()) {
                        return new AppendEntriesResponse(
                                currentTerm, false, Math.max(0L, snapshotLastIndex - 1),
                                snapshotLastTerm, snapshotLastIndex);
                    }
                } else {
                    Optional<LogEntry> prevEntry = readUnchecked(request.prevLogIndex());
                    if (prevEntry.isEmpty()) {
                        long lastIdx = lastLogIndexLocked();
                        return new AppendEntriesResponse(currentTerm, false, lastIdx, 0L, lastIdx + 1);
                    }
                    long conflictTerm = prevEntry.get().term();
                    if (conflictTerm != request.prevLogTerm()) {
                        long firstIndexOfTerm = findFirstIndexOfTermLocked(conflictTerm, request.prevLogIndex());
                        return new AppendEntriesResponse(
                                currentTerm, false, Math.max(0L, firstIndexOfTerm - 1),
                                conflictTerm, firstIndexOfTerm);
                    }
                }
            }

            // Validate incoming entries are strictly contiguous starting at prevLogIndex + 1 before mutating WAL
            List<LogEntry> entries = request.entries();
            for (int i = 0; i < entries.size(); i++) {
                long expectedIndex = request.prevLogIndex() + 1 + i;
                if (entries.get(i).index() != expectedIndex) {
                    return new AppendEntriesResponse(currentTerm, false, lastLogIndexLocked());
                }
            }

            // Reconcile incoming entries: truncate conflicting suffix and append new entries
            for (int i = 0; i < entries.size(); i++) {
                LogEntry incoming = entries.get(i);
                if (incoming.index() <= snapshotLastIndex) {
                    continue;
                }
                Optional<LogEntry> existing = readUnchecked(incoming.index());
                if (existing.isPresent()) {
                    if (existing.get().term() != incoming.term()) {
                        if (incoming.index() <= commitIndex) {
                            return new AppendEntriesResponse(currentTerm, false, commitIndex);
                        }
                        truncateSuffixUnchecked(incoming.index());
                        appendBatchUnchecked(entries.subList(i, entries.size()));
                        break;
                    }
                } else {
                    appendBatchUnchecked(entries.subList(i, entries.size()));
                    break;
                }
            }

            long lastNewIndex = entries.isEmpty()
                    ? request.prevLogIndex()
                    : entries.getLast().index();
            boolean applySynchronously = false;
            if (request.leaderCommit() > commitIndex) {
                long newCommit = Math.min(request.leaderCommit(), Math.min(lastNewIndex, lastLogIndexLocked()));
                if (newCommit > commitIndex) {
                    commitIndex = newCommit;
                    applySynchronously = signalOrDeferApplyLocked();
                }
            }

            AppendEntriesResponse response = new AppendEntriesResponse(currentTerm, true, lastNewIndex);
            if (!applySynchronously) {
                return response;
            }
            lock.unlock();
            try {
                drainCommittedToStateMachine();
            } finally {
                lock.lock();
            }
            return response;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest request) {
        Objects.requireNonNull(request, "request must not be null");

        stateMachineLock.lock();
        try {
            lock.lock();
            try {
                ensureOpen();
                if (request.term() < currentTerm) {
                    return new InstallSnapshotResponse(currentTerm, false);
                }

                if (request.term() > currentTerm) {
                    stepDownToFollowerLocked(request.term(), Optional.of(request.leaderId()));
                } else {
                    if (role == RaftRole.CANDIDATE) {
                        role = RaftRole.FOLLOWER;
                    }
                    leaderId = Optional.of(request.leaderId());
                }
                resetElectionDeadlineLocked();

                // Ignore stale or already-applied snapshots
                if (request.lastIncludedIndex() <= commitIndex
                        || request.lastIncludedIndex() <= snapshotLastIndex) {
                    return new InstallSnapshotResponse(currentTerm, false);
                }

                Snapshot snapshot = new Snapshot(
                        request.lastIncludedIndex(),
                        request.lastIncludedTerm(),
                        request.data());
                if (snapshotStore != null) {
                    saveSnapshotUnchecked(snapshot);
                }

                Optional<LogEntry> matchingEntry = readUnchecked(request.lastIncludedIndex());
                if (matchingEntry.isPresent()
                        && matchingEntry.get().term() == request.lastIncludedTerm()
                        && wal.firstIndex() > 0) {
                    truncatePrefixUnchecked(request.lastIncludedIndex());
                } else {
                    resetWalToIndexUnchecked(request.lastIncludedIndex() + 1);
                }

                if (stateMachine instanceof SnapshotStateMachine ssm) {
                    ssm.restoreSnapshot(request.data());
                }

                latestSnapshot = snapshot;
                snapshotLastIndex = request.lastIncludedIndex();
                snapshotLastTerm = request.lastIncludedTerm();
                commitIndex = request.lastIncludedIndex();
                lastApplied = request.lastIncludedIndex();
                return new InstallSnapshotResponse(currentTerm, true);
            } finally {
                lock.unlock();
            }
        } finally {
            stateMachineLock.unlock();
        }
    }

    /**
     * Reads a single committed log entry ({@code index <= commitIndex}).
     */
    public Optional<LogEntry> readCommitted(long index) throws IOException {
        lock.lock();
        try {
            ensureOpen();
            if (index < 1 || index > commitIndex) {
                return Optional.empty();
            }
            return wal.read(index);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Reads committed log entries within {@code [fromIndex, min(toIndexInclusive, commitIndex)]}.
     */
    public List<LogEntry> readCommittedRange(long fromIndex, long toIndexInclusive) throws IOException {
        if (fromIndex < 1) {
            throw new IllegalArgumentException("fromIndex must be >= 1, got: " + fromIndex);
        }

        lock.lock();
        try {
            ensureOpen();
            if (toIndexInclusive < fromIndex || commitIndex == 0 || fromIndex > commitIndex) {
                return List.of();
            }
            return wal.readRange(fromIndex, Math.min(toIndexInclusive, commitIndex));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Implements Raft §8 {@code ReadIndex} for linearizable reads: records the current commit
     * barrier ({@code max(commitIndex, leaderNoOpIndex)}), confirms active leadership with a
     * quorum round of heartbeats so a partitioned stale leader cannot serve stale data, and waits
     * until {@code lastApplied >= readIndex}.
     *
     * @return a future completing with the confirmed {@code readIndex}, or failing with
     *         {@link NotLeaderException} if this node is not (or ceases to be) leader, or
     *         {@link IOException} if a quorum cannot be reached
     */
    public CompletableFuture<Long> readIndex() {
        record HeartbeatProbe(String peerId, AppendEntriesRequest request) {
        }

        final long readTerm;
        final long readIdx;
        final List<HeartbeatProbe> probes;
        ScheduledExecutorService immediateExecutor = null;

        lock.lock();
        try {
            if (closed) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("RaftNode is closed: " + config.nodeId()));
            }
            if (role != RaftRole.LEADER) {
                return CompletableFuture.failedFuture(new NotLeaderException(leaderId));
            }

            readTerm = currentTerm;
            readIdx = Math.max(commitIndex, leaderNoOpIndex);

            if (config.quorumSize() == 1) {
                if (lastApplied >= readIdx) {
                    return CompletableFuture.completedFuture(readIdx);
                }
                CompletableFuture<Long> localFuture = new CompletableFuture<>();
                pendingReadIndexes.computeIfAbsent(readIdx, k -> new ArrayList<>()).add(localFuture);
                return localFuture;
            }

            long lastLogIdx = lastLogIndexLocked();
            probes = new ArrayList<>(config.peerIds().size());
            for (String peerId : config.peerIds()) {
                long peerNext = nextIndex.getOrDefault(peerId, lastLogIdx + 1);
                long prevLogIndex = Math.max(0L, peerNext - 1);
                long prevLogTerm = readTermAtLocked(prevLogIndex);
                AppendEntriesRequest heartbeat = new AppendEntriesRequest(
                        readTerm, config.nodeId(), prevLogIndex, prevLogTerm, List.of(), commitIndex);
                probes.add(new HeartbeatProbe(peerId, heartbeat));
            }

            if (commitIndex < leaderNoOpIndex && started && scheduler != null && !scheduler.isShutdown()) {
                immediateExecutor = scheduler;
            }
        } finally {
            lock.unlock();
        }

        if (immediateExecutor != null) {
            triggerImmediateReplication(immediateExecutor);
        }

        CompletableFuture<Long> future = new CompletableFuture<>();
        AtomicInteger acks = new AtomicInteger(1); // leader itself
        AtomicInteger failures = new AtomicInteger(0);
        int maxFailuresAllowed = config.clusterSize() - config.quorumSize();

        for (HeartbeatProbe probe : probes) {
            transport.sendAppendEntries(probe.peerId(), probe.request()).whenComplete((response, error) -> {
                if (error != null || response == null) {
                    if (failures.incrementAndGet() > maxFailuresAllowed) {
                        future.completeExceptionally(
                                new IOException("Lost quorum while confirming ReadIndex", error));
                    }
                    return;
                }

                lock.lock();
                try {
                    if (closed) {
                        future.completeExceptionally(
                                new IllegalStateException("RaftNode is closed: " + config.nodeId()));
                        return;
                    }
                    if (response.term() > currentTerm) {
                        stepDownToFollowerLocked(response.term(), Optional.empty());
                        future.completeExceptionally(new NotLeaderException(leaderId));
                        return;
                    }
                    if (role != RaftRole.LEADER || currentTerm != readTerm) {
                        future.completeExceptionally(new NotLeaderException(leaderId));
                        return;
                    }
                    if (acks.incrementAndGet() == config.quorumSize()) {
                        if (lastApplied >= readIdx) {
                            future.complete(readIdx);
                        } else {
                            pendingReadIndexes.computeIfAbsent(readIdx, k -> new ArrayList<>()).add(future);
                        }
                    }
                } finally {
                    lock.unlock();
                }
            });
        }
        return future;
    }

    /**
     * Performs a linearizable single-entry read backed by Raft §8 {@link #readIndex()}.
     */
    public CompletableFuture<Optional<LogEntry>> readCommittedLinearizable(long index) {
        return readIndex().thenCompose(confirmedReadIndex -> {
            lock.lock();
            try {
                ensureOpen();
                if (index < 1 || index > confirmedReadIndex) {
                    return CompletableFuture.completedFuture(Optional.empty());
                }
                return CompletableFuture.completedFuture(wal.read(index));
            } catch (IOException | RuntimeException e) {
                return CompletableFuture.failedFuture(e);
            } finally {
                lock.unlock();
            }
        });
    }

    /**
     * Performs a linearizable range read within {@code [fromIndex, min(toIndexInclusive, readIndex)]}
     * backed by Raft §8 {@link #readIndex()}.
     */
    public CompletableFuture<List<LogEntry>> readCommittedRangeLinearizable(
            long fromIndex, long toIndexInclusive) {
        if (fromIndex < 1) {
            throw new IllegalArgumentException("fromIndex must be >= 1, got: " + fromIndex);
        }
        return readIndex().thenCompose(confirmedReadIndex -> {
            lock.lock();
            try {
                ensureOpen();
                if (toIndexInclusive < fromIndex || confirmedReadIndex == 0 || fromIndex > confirmedReadIndex) {
                    return CompletableFuture.completedFuture(List.of());
                }
                return CompletableFuture.completedFuture(
                        wal.readRange(fromIndex, Math.min(toIndexInclusive, confirmedReadIndex)));
            } catch (IOException | RuntimeException e) {
                return CompletableFuture.failedFuture(e);
            } finally {
                lock.unlock();
            }
        });
    }

    public String nodeId() {
        return config.nodeId();
    }

    public RaftRole role() {
        lock.lock();
        try {
            return role;
        } finally {
            lock.unlock();
        }
    }

    public long currentTerm() {
        lock.lock();
        try {
            return currentTerm;
        } finally {
            lock.unlock();
        }
    }

    public Optional<String> votedFor() {
        lock.lock();
        try {
            return votedFor;
        } finally {
            lock.unlock();
        }
    }

    public Optional<String> leaderId() {
        lock.lock();
        try {
            return leaderId;
        } finally {
            lock.unlock();
        }
    }

    public long commitIndex() {
        lock.lock();
        try {
            return commitIndex;
        } finally {
            lock.unlock();
        }
    }

    public long lastApplied() {
        lock.lock();
        try {
            return lastApplied;
        } finally {
            lock.unlock();
        }
    }

    public long lastLogIndex() {
        lock.lock();
        try {
            return lastLogIndexLocked();
        } finally {
            lock.unlock();
        }
    }

    public long lastLogTerm() {
        lock.lock();
        try {
            return lastLogTermLocked();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() throws IOException {
        ScheduledExecutorService toShutdown;
        Thread applierToStop;
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            toShutdown = scheduler;
            scheduler = null;
            applierToStop = applierThread;
            applierThread = null;
            applyAvailable.signalAll();
            failPendingProposalsLocked();
            failPendingReadIndexesLocked(new IllegalStateException("RaftNode is closed: " + config.nodeId()));
        } finally {
            lock.unlock();
        }

        if (toShutdown != null) {
            toShutdown.shutdownNow();
        }
        if (applierToStop != null && applierToStop != Thread.currentThread()) {
            try {
                applierToStop.join(2000L);
                if (applierToStop.isAlive()) {
                    applierToStop.interrupt();
                    applierToStop.join(1000L);
                }
            } catch (InterruptedException e) {
                applierToStop.interrupt();
                Thread.currentThread().interrupt();
            }
        }

        IOException firstError = null;
        firstError = closeQuietly(transport, firstError);
        firstError = closeQuietly(stateStore, firstError);
        if (snapshotStore != null) {
            firstError = closeQuietly(snapshotStore, firstError);
        }
        firstError = closeQuietly(wal, firstError);
        if (firstError != null) {
            throw firstError;
        }
    }

    private void onTimerTick() {
        boolean shouldElect = false;
        boolean shouldHeartbeat = false;

        lock.lock();
        try {
            if (closed) {
                return;
            }
            if (role == RaftRole.LEADER) {
                if (System.nanoTime() >= nextHeartbeatNanos) {
                    shouldHeartbeat = true;
                }
            } else if (System.nanoTime() >= electionDeadlineNanos) {
                shouldElect = true;
            }
        } finally {
            lock.unlock();
        }

        if (shouldHeartbeat) {
            sendHeartbeats();
        } else if (shouldElect) {
            startElection();
        }
    }

    private void handleRequestVoteResponse(
            long electionTerm, RequestVoteResponse response, AtomicInteger votesGranted) {
        ScheduledExecutorService immediateExecutor = null;
        boolean applySynchronously = false;
        lock.lock();
        try {
            if (closed) {
                return;
            }
            if (response.term() > currentTerm) {
                stepDownToFollowerLocked(response.term(), Optional.empty());
                return;
            }
            if (role != RaftRole.CANDIDATE || currentTerm != electionTerm) {
                return;
            }
            if (response.voteGranted() && votesGranted.incrementAndGet() >= config.quorumSize()) {
                applySynchronously = becomeLeaderLocked();
                if (started && scheduler != null && !scheduler.isShutdown()) {
                    immediateExecutor = scheduler;
                }
            }
        } finally {
            lock.unlock();
        }

        if (applySynchronously) {
            drainCommittedToStateMachine();
        }
        if (immediateExecutor != null) {
            triggerImmediateReplication(immediateExecutor);
        }
    }

    private void handleAppendEntriesResponse(
            String peerId, long sentTerm, AppendEntriesResponse response) {
        ScheduledExecutorService immediateExecutor = null;
        boolean applySynchronously = false;
        lock.lock();
        try {
            if (closed) {
                return;
            }
            if (response.term() > currentTerm) {
                stepDownToFollowerLocked(response.term(), Optional.empty());
                return;
            }
            if (role != RaftRole.LEADER || currentTerm != sentTerm) {
                return;
            }
            if (response.success()) {
                long prevMatch = matchIndex.getOrDefault(peerId, 0L);
                long updatedMatch = Math.max(prevMatch, response.matchIndex());
                matchIndex.put(peerId, updatedMatch);
                nextIndex.put(peerId, updatedMatch + 1);
                applySynchronously = advanceCommitIndexLocked();
                if (started && scheduler != null && !scheduler.isShutdown()
                        && updatedMatch > prevMatch && updatedMatch < lastLogIndexLocked()) {
                    immediateExecutor = scheduler;
                }
            } else {
                long currentNext = nextIndex.getOrDefault(peerId, 1L);
                long backtracked;
                if (response.conflictIndex() > 0) {
                    if (response.conflictTerm() > 0) {
                        long searchUpper = Math.min(currentNext - 1, lastLogIndexLocked());
                        long lastWithConflictTerm = findLastIndexOfTermLocked(response.conflictTerm(), searchUpper);
                        backtracked = (lastWithConflictTerm > 0)
                                ? lastWithConflictTerm + 1
                                : response.conflictIndex();
                    } else {
                        backtracked = response.conflictIndex();
                    }
                } else {
                    backtracked = Math.min(currentNext - 1, response.matchIndex() + 1);
                }
                nextIndex.put(peerId, Math.max(1L, backtracked));
            }
        } finally {
            lock.unlock();
        }

        if (applySynchronously) {
            drainCommittedToStateMachine();
        }
        if (immediateExecutor != null) {
            triggerImmediateReplication(immediateExecutor);
        }
    }

    private long findFirstIndexOfTermLocked(long term, long fromIndexInclusive) {
        long minIndex = Math.max(1L, Math.max(snapshotLastIndex + 1, wal.firstIndex()));
        long first = fromIndexInclusive;
        for (long idx = fromIndexInclusive - 1; idx >= minIndex; idx--) {
            Optional<LogEntry> entry = readUnchecked(idx);
            if (entry.isEmpty() || entry.get().term() != term) {
                break;
            }
            first = idx;
        }
        return first;
    }

    private long findLastIndexOfTermLocked(long term, long upperIndexInclusive) {
        if (upperIndexInclusive < 1) {
            return 0L;
        }
        long minIndex = Math.max(1L, Math.max(snapshotLastIndex + 1, wal.firstIndex()));
        for (long idx = upperIndexInclusive; idx >= minIndex; idx--) {
            Optional<LogEntry> entry = readUnchecked(idx);
            if (entry.isEmpty()) {
                continue;
            }
            long entryTerm = entry.get().term();
            if (entryTerm == term) {
                return idx;
            }
            if (entryTerm < term) {
                return 0L;
            }
        }
        if (snapshotLastIndex > 0 && snapshotLastIndex <= upperIndexInclusive && snapshotLastTerm == term) {
            return snapshotLastIndex;
        }
        return 0L;
    }

    private void triggerImmediateReplication(ScheduledExecutorService executor) {
        try {
            executor.execute(() -> {
                try {
                    sendHeartbeats();
                } catch (IllegalStateException ignored) {
                    // Node closed concurrently between scheduling and execution.
                }
            });
        } catch (RejectedExecutionException ignored) {
            // Scheduler shut down concurrently.
        }
    }

    private void handleInstallSnapshotResponse(
            String peerId, long sentTerm, long snapshotIndex, InstallSnapshotResponse response) {
        lock.lock();
        try {
            if (closed) {
                return;
            }
            if (response.term() > currentTerm) {
                stepDownToFollowerLocked(response.term(), Optional.empty());
                return;
            }
            if (role != RaftRole.LEADER || currentTerm != sentTerm) {
                return;
            }
            if (response.accepted()) {
                long updatedMatch = Math.max(matchIndex.getOrDefault(peerId, 0L), snapshotIndex);
                matchIndex.put(peerId, updatedMatch);
                nextIndex.put(peerId, Math.max(nextIndex.getOrDefault(peerId, 1L), updatedMatch + 1));
            }
        } finally {
            lock.unlock();
        }
    }

    private void clearInFlightPeer(String peerId) {
        lock.lock();
        try {
            inFlightReplicationPeers.remove(peerId);
        } finally {
            lock.unlock();
        }
    }

    private boolean becomeLeaderLocked() {
        role = RaftRole.LEADER;
        leaderId = Optional.of(config.nodeId());
        nextHeartbeatNanos = System.nanoTime();
        nextIndex.clear();
        matchIndex.clear();
        inFlightReplicationPeers.clear();

        // Raft §5.4.2: append a 0-byte no-op entry in the newly elected term so prior-term entries
        // commit immediately without waiting for a new client write.
        long noOpIndex = lastLogIndexLocked() + 1;
        appendUnchecked(new LogEntry(currentTerm, noOpIndex, new byte[0]));
        leaderNoOpIndex = noOpIndex;

        for (String peerId : config.peerIds()) {
            nextIndex.put(peerId, noOpIndex);
            matchIndex.put(peerId, 0L);
        }

        if (config.quorumSize() == 1) {
            return advanceCommitIndexLocked();
        }
        return false;
    }

    private void stepDownToFollowerLocked(long newTerm, Optional<String> newLeaderId) {
        currentTerm = newTerm;
        votedFor = Optional.empty();
        role = RaftRole.FOLLOWER;
        leaderId = newLeaderId;
        leaderNoOpIndex = 0L;
        inFlightReplicationPeers.clear();
        failPendingProposalsLocked();
        failPendingReadIndexesLocked(new NotLeaderException(leaderId));
        persistStateLocked();
        resetElectionDeadlineLocked();
    }

    private boolean advanceCommitIndexLocked() {
        long lastLog = lastLogIndexLocked();
        for (long candidateIdx = lastLog; candidateIdx > commitIndex; candidateIdx--) {
            Optional<LogEntry> entry = readUnchecked(candidateIdx);
            // Raft §5.4.2: a leader may only advance commitIndex for entries from its current term
            if (entry.isEmpty() || entry.get().term() != currentTerm) {
                continue;
            }

            int replicatedCount = 1; // leader itself
            for (String peerId : config.peerIds()) {
                if (matchIndex.getOrDefault(peerId, 0L) >= candidateIdx) {
                    replicatedCount++;
                }
            }
            if (replicatedCount >= config.quorumSize()) {
                commitIndex = candidateIdx;
                boolean applySynchronously = signalOrDeferApplyLocked();
                completePendingProposalsLocked();
                return applySynchronously;
            }
        }
        return false;
    }

    /**
     * Signals the dedicated applier worker when {@link #start()} is active; otherwise returns
     * {@code true} so the caller drains committed entries outside {@code RaftNode.lock} in
     * deterministic single-threaded test mode.
     */
    private boolean signalOrDeferApplyLocked() {
        if (lastApplied >= commitIndex) {
            return false;
        }
        if (started && applierThread != null) {
            applyAvailable.signal();
            return false;
        }
        return true;
    }

    private void applierLoop() {
        while (true) {
            lock.lock();
            try {
                while (!closed && lastApplied >= commitIndex) {
                    applyAvailable.await();
                }
                if (closed) {
                    return;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                lock.unlock();
            }
            drainCommittedToStateMachine();
        }
    }

    /**
     * Applies committed WAL entries in strict sequential index order while holding only
     * {@code stateMachineLock} (never {@code RaftNode.lock}), preventing slow state machines from
     * stalling incoming heartbeats, elections, or client proposals.
     */
    private void drainCommittedToStateMachine() {
        stateMachineLock.lock();
        try {
            while (true) {
                List<LogEntry> batch;
                lock.lock();
                try {
                    if (closed || lastApplied >= commitIndex) {
                        return;
                    }
                    long from = lastApplied + 1;
                    long to = Math.min(commitIndex, from + 255);
                    batch = new ArrayList<>((int) (to - from + 1));
                    for (long idx = from; idx <= to; idx++) {
                        long currentIdx = idx;
                        batch.add(readUnchecked(currentIdx).orElseThrow(() ->
                                new IllegalStateException("Missing committed WAL entry at index " + currentIdx)));
                    }
                } finally {
                    lock.unlock();
                }

                for (LogEntry entry : batch) {
                    stateMachine.apply(entry);
                    lock.lock();
                    try {
                        if (entry.index() > lastApplied) {
                            lastApplied = entry.index();
                        }
                        completePendingReadIndexesLocked();
                        if (closed) {
                            return;
                        }
                    } finally {
                        lock.unlock();
                    }
                }
            }
        } finally {
            stateMachineLock.unlock();
        }
    }

    private void completePendingProposalsLocked() {
        Iterator<Map.Entry<Long, CompletableFuture<Long>>> it = pendingProposals.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<Long, CompletableFuture<Long>> entry = it.next();
            if (entry.getKey() <= commitIndex) {
                entry.getValue().complete(entry.getKey());
                it.remove();
            } else {
                break;
            }
        }
    }

    private void failPendingProposalsLocked() {
        if (pendingProposals.isEmpty()) {
            return;
        }
        NotLeaderException cause = new NotLeaderException(leaderId);
        for (CompletableFuture<Long> future : pendingProposals.values()) {
            future.completeExceptionally(cause);
        }
        pendingProposals.clear();
    }

    private void completePendingReadIndexesLocked() {
        if (pendingReadIndexes.isEmpty()) {
            return;
        }
        Iterator<Map.Entry<Long, List<CompletableFuture<Long>>>> it = pendingReadIndexes.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<Long, List<CompletableFuture<Long>>> entry = it.next();
            if (entry.getKey() <= lastApplied) {
                for (CompletableFuture<Long> future : entry.getValue()) {
                    future.complete(entry.getKey());
                }
                it.remove();
            } else {
                break;
            }
        }
    }

    private void failPendingReadIndexesLocked(Throwable cause) {
        if (pendingReadIndexes.isEmpty()) {
            return;
        }
        for (List<CompletableFuture<Long>> futures : pendingReadIndexes.values()) {
            for (CompletableFuture<Long> future : futures) {
                future.completeExceptionally(cause);
            }
        }
        pendingReadIndexes.clear();
    }

    private boolean isCandidateLogUpToDateLocked(long candidateLastTerm, long candidateLastIndex) {
        long myLastTerm = lastLogTermLocked();
        if (candidateLastTerm != myLastTerm) {
            return candidateLastTerm > myLastTerm;
        }
        return candidateLastIndex >= lastLogIndexLocked();
    }

    private long lastLogIndexLocked() {
        return Math.max(wal.lastIndex(), snapshotLastIndex);
    }

    private long lastLogTermLocked() {
        if (wal.lastIndex() > snapshotLastIndex) {
            return wal.lastTerm();
        }
        return snapshotLastTerm;
    }

    private void persistStateLocked() {
        try {
            stateStore.save(new RaftState(currentTerm, votedFor));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to persist Raft state", e);
        }
    }

    private void resetElectionDeadlineLocked() {
        long minNanos = config.electionTimeoutMin().toNanos();
        long maxNanos = config.electionTimeoutMax().toNanos();
        long timeoutNanos = (minNanos == maxNanos)
                ? minNanos
                : ThreadLocalRandom.current().nextLong(minNanos, maxNanos + 1);
        electionDeadlineNanos = System.nanoTime() + timeoutNanos;
    }

    private List<LogEntry> readCappedEntriesLocked(long fromIndex, long lastLogIdx) {
        if (fromIndex > lastLogIdx) {
            return List.of();
        }
        long cappedEnd = Math.min(lastLogIdx, fromIndex + config.maxAppendEntriesCount() - 1L);
        List<LogEntry> candidates = readRangeUnchecked(fromIndex, cappedEnd);
        if (candidates.size() <= 1) {
            return candidates;
        }

        int maxBytes = config.maxAppendEntriesBytes();
        List<LogEntry> bounded = new ArrayList<>(candidates.size());
        long accumulatedBytes = 0L;
        for (LogEntry entry : candidates) {
            int entryBytes = entry.payloadLength();
            // Always include at least the first entry so a single oversized entry still makes progress.
            if (!bounded.isEmpty() && accumulatedBytes + entryBytes > maxBytes) {
                break;
            }
            bounded.add(entry);
            accumulatedBytes += entryBytes;
        }
        return bounded;
    }

    private long readTermAtLocked(long index) {
        if (index == 0) {
            return 0L;
        }
        if (index == snapshotLastIndex) {
            return snapshotLastTerm;
        }
        return readUnchecked(index).map(LogEntry::term).orElse(0L);
    }

    private Optional<Snapshot> loadSnapshotUnchecked() {
        try {
            return snapshotStore.load();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load Raft snapshot", e);
        }
    }

    private void saveSnapshotUnchecked(Snapshot snapshot) {
        try {
            snapshotStore.save(snapshot);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to persist Raft snapshot", e);
        }
    }

    private void truncatePrefixUnchecked(long upToIndexInclusive) {
        try {
            wal.truncatePrefix(upToIndexInclusive);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to compact WAL up to index " + upToIndexInclusive, e);
        }
    }

    private void resetWalToIndexUnchecked(long nextBaseIndex) {
        try {
            wal.resetToIndex(nextBaseIndex);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to reset WAL to baseIndex " + nextBaseIndex, e);
        }
    }

    private Optional<LogEntry> readUnchecked(long index) {
        try {
            return wal.read(index);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read WAL entry at index " + index, e);
        }
    }

    private List<LogEntry> readRangeUnchecked(long fromIndex, long toIndexInclusive) {
        try {
            return wal.readRange(fromIndex, toIndexInclusive);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "Failed to read WAL range [" + fromIndex + ", " + toIndexInclusive + "]", e);
        }
    }

    private void appendUnchecked(LogEntry entry) {
        try {
            wal.append(entry);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append WAL entry at index " + entry.index(), e);
        }
    }

    private void appendBatchUnchecked(List<LogEntry> entries) {
        try {
            wal.appendBatch(entries);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append WAL batch", e);
        }
    }

    private void truncateSuffixUnchecked(long fromIndex) {
        try {
            wal.truncateSuffix(fromIndex);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to truncate WAL from index " + fromIndex, e);
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("RaftNode is closed: " + config.nodeId());
        }
    }

    private static IOException closeQuietly(AutoCloseable resource, IOException existing) {
        try {
            resource.close();
            return existing;
        } catch (IOException e) {
            if (existing == null) {
                return e;
            }
            existing.addSuppressed(e);
            return existing;
        } catch (Exception e) {
            IOException wrapped = new IOException("Failed to close resource", e);
            if (existing == null) {
                return wrapped;
            }
            existing.addSuppressed(wrapped);
            return existing;
        }
    }
}
