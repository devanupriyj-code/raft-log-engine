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
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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

    // Persistent Raft hard-state (mirrors stateStore)
    private long currentTerm;
    private Optional<String> votedFor;

    // Latest installed/taken snapshot metadata
    private long snapshotLastIndex = 0L;
    private long snapshotLastTerm = 0L;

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

    private ScheduledExecutorService scheduler;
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
        final RequestVoteRequest voteRequest;
        final long electionTerm;
        final List<String> peers;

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
                becomeLeaderLocked();
                return;
            }

            electionTerm = currentTerm;
            voteRequest = new RequestVoteRequest(
                    electionTerm,
                    config.nodeId(),
                    lastLogIndexLocked(),
                    lastLogTermLocked());
            peers = config.peerIds();
        } finally {
            lock.unlock();
        }

        AtomicInteger votesGranted = new AtomicInteger(1); // self-vote
        for (String peerId : peers) {
            transport.sendRequestVote(peerId, voteRequest).whenComplete((response, error) -> {
                if (error != null || response == null) {
                    return;
                }
                handleRequestVoteResponse(electionTerm, response, votesGranted);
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
        record OutboundSnapshot(String peerId, InstallSnapshotRequest request, long sentTerm) {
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
                if (snapshotLastIndex > 0 && peerNext <= snapshotLastIndex && snapshotStore != null) {
                    Snapshot snap = loadSnapshotUnchecked().orElseThrow(() ->
                            new IllegalStateException("Snapshot metadata set without persisted snapshot"));
                    InstallSnapshotRequest snapReq = new InstallSnapshotRequest(
                            currentTerm,
                            config.nodeId(),
                            snap.lastIncludedIndex(),
                            snap.lastIncludedTerm(),
                            snap.data());
                    outboundSnapshots.add(new OutboundSnapshot(peerId, snapReq, currentTerm));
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
                transport.sendInstallSnapshot(call.peerId(), call.request())
                        .whenComplete((response, error) -> {
                            clearInFlightPeer(call.peerId());
                            if (error != null || response == null) {
                                return;
                            }
                            handleInstallSnapshotResponse(
                                    call.peerId(),
                                    call.sentTerm(),
                                    call.request().lastIncludedIndex(),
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
                return snapshotStore.load().orElseThrow(() ->
                        new IllegalStateException("Snapshot metadata exists without persisted snapshot"));
            }

            long snapIndex = lastApplied;
            long snapTerm = readTermAtLocked(snapIndex);
            byte[] data = ssm.takeSnapshot();
            Snapshot snapshot = new Snapshot(snapIndex, snapTerm, data);

            // Persist snapshot durably BEFORE compacting the WAL prefix
            snapshotStore.save(snapshot);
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

            CompletableFuture<Long> future = new CompletableFuture<>();
            pendingProposals.put(nextLogIndex, future);

            if (config.quorumSize() == 1) {
                advanceCommitIndexLocked();
            }
            return future;
        } finally {
            lock.unlock();
        }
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

            // Log consistency check at prevLogIndex / prevLogTerm
            if (request.prevLogIndex() > 0) {
                if (request.prevLogIndex() < snapshotLastIndex) {
                    return new AppendEntriesResponse(currentTerm, false, snapshotLastIndex);
                } else if (request.prevLogIndex() == snapshotLastIndex) {
                    if (snapshotLastTerm != request.prevLogTerm()) {
                        return new AppendEntriesResponse(currentTerm, false, snapshotLastIndex - 1);
                    }
                } else {
                    Optional<LogEntry> prevEntry = readUnchecked(request.prevLogIndex());
                    if (prevEntry.isEmpty()) {
                        return new AppendEntriesResponse(currentTerm, false, lastLogIndexLocked());
                    }
                    if (prevEntry.get().term() != request.prevLogTerm()) {
                        return new AppendEntriesResponse(currentTerm, false, request.prevLogIndex() - 1);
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
            if (request.leaderCommit() > commitIndex) {
                commitIndex = Math.min(request.leaderCommit(), Math.min(lastNewIndex, lastLogIndexLocked()));
                applyCommittedEntriesLocked();
            }

            return new AppendEntriesResponse(currentTerm, true, lastNewIndex);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest request) {
        Objects.requireNonNull(request, "request must not be null");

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

            snapshotLastIndex = request.lastIncludedIndex();
            snapshotLastTerm = request.lastIncludedTerm();
            commitIndex = request.lastIncludedIndex();
            lastApplied = request.lastIncludedIndex();
            return new InstallSnapshotResponse(currentTerm, true);
        } finally {
            lock.unlock();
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
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            toShutdown = scheduler;
            scheduler = null;
            failPendingProposalsLocked();
        } finally {
            lock.unlock();
        }

        if (toShutdown != null) {
            toShutdown.shutdownNow();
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
                becomeLeaderLocked();
            }
        } finally {
            lock.unlock();
        }
    }

    private void handleAppendEntriesResponse(
            String peerId, long sentTerm, AppendEntriesResponse response) {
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
                advanceCommitIndexLocked();
            } else {
                long currentNext = nextIndex.getOrDefault(peerId, 1L);
                long backtracked = Math.max(1L, Math.min(currentNext - 1, response.matchIndex() + 1));
                nextIndex.put(peerId, backtracked);
            }
        } finally {
            lock.unlock();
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

    private void becomeLeaderLocked() {
        role = RaftRole.LEADER;
        leaderId = Optional.of(config.nodeId());
        nextHeartbeatNanos = System.nanoTime();
        nextIndex.clear();
        matchIndex.clear();
        inFlightReplicationPeers.clear();
        long initialNext = lastLogIndexLocked() + 1;
        for (String peerId : config.peerIds()) {
            nextIndex.put(peerId, initialNext);
            matchIndex.put(peerId, 0L);
        }
    }

    private void stepDownToFollowerLocked(long newTerm, Optional<String> newLeaderId) {
        currentTerm = newTerm;
        votedFor = Optional.empty();
        role = RaftRole.FOLLOWER;
        leaderId = newLeaderId;
        inFlightReplicationPeers.clear();
        failPendingProposalsLocked();
        persistStateLocked();
        resetElectionDeadlineLocked();
    }

    private void advanceCommitIndexLocked() {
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
                applyCommittedEntriesLocked();
                completePendingProposalsLocked();
                break;
            }
        }
    }

    private void applyCommittedEntriesLocked() {
        while (lastApplied < commitIndex) {
            long nextApply = lastApplied + 1;
            LogEntry entry = readUnchecked(nextApply).orElseThrow(() ->
                    new IllegalStateException("Missing committed WAL entry at index " + nextApply));
            stateMachine.apply(entry);
            lastApplied = nextApply;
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
