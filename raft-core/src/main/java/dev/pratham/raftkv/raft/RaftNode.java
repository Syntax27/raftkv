package dev.pratham.raftkv.raft;

import dev.pratham.raftkv.raft.ReplicationTracker.Progress;
import dev.pratham.raftkv.raft.message.AppendEntries;
import dev.pratham.raftkv.raft.message.AppendEntriesReply;
import dev.pratham.raftkv.raft.message.Envelope;
import dev.pratham.raftkv.raft.message.RaftMessage;
import dev.pratham.raftkv.raft.message.RequestVote;
import dev.pratham.raftkv.raft.message.RequestVoteReply;
import dev.pratham.raftkv.raft.storage.MetaStore;
import dev.pratham.raftkv.raft.storage.PersistentState;
import dev.pratham.raftkv.raft.storage.RaftLog;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One Raft peer, written against Figure 2 of the paper.
 *
 * <p>The class is not thread-safe on purpose: every method must be called from a single thread
 * (the {@link RaftLoop} in production, the simulator in tests). Outgoing messages are buffered and
 * only handed to the transport in {@link #flush()}, after the log has been fsynced. That one rule
 * gives "persist before you reply" for every RPC, and lets a burst of client commands share a
 * single fsync (group commit).
 *
 * <p>A driver calls {@link #handle}, {@link #propose}, {@link #read} and {@link #tick} as events
 * arrive, then {@link #flush()} once per batch.
 */
public final class RaftNode {

    public static final int NONE = -1;

    private static final Logger log = LoggerFactory.getLogger(RaftNode.class);
    /** Sync interval when {@link PlantedBugs#ackBeforeFsync()} is on. */
    private static final long LAZY_SYNC_MS = 1_000;

    private final RaftConfig config;
    private final int id;
    private final int majority;
    private final RaftLog raftLog;
    private final MetaStore metaStore;
    private final StateMachine stateMachine;
    private final Transport transport;
    private final Clock clock;
    private final ElectionTimer electionTimer;

    // Persistent state (Figure 2), written through metaStore before any reply leaves.
    private long currentTerm;
    private int votedFor;

    // Volatile state.
    private Role role = Role.FOLLOWER;
    private int leaderId = NONE;
    private long commitIndex;
    private long lastApplied;
    private long durableIndex;
    private boolean logDirty;
    private long lastSyncAt;

    // Candidate state.
    private final Set<Integer> votes = new TreeSet<>();

    // Leader state.
    private ReplicationTracker tracker;
    private long nextHeartbeatAt;
    private long round;
    private boolean replicationPending;
    private final NavigableMap<Long, Proposal> proposals = new TreeMap<>();
    private final ArrayDeque<PendingRead> reads = new ArrayDeque<>();

    private final List<Envelope> outbox = new ArrayList<>();

    private record Proposal(long term, Consumer<Outcome> callback) {}

    private static final class PendingRead {
        final Supplier<byte[]> query;
        final Consumer<Outcome> callback;
        long readIndex = -1;
        long round;

        PendingRead(Supplier<byte[]> query, Consumer<Outcome> callback) {
            this.query = query;
            this.callback = callback;
        }
    }

    public RaftNode(
            RaftConfig config,
            RaftLog raftLog,
            MetaStore metaStore,
            StateMachine stateMachine,
            Transport transport,
            Clock clock,
            Random random) {
        this.config = config;
        this.id = config.nodeId();
        this.majority = config.majority();
        this.raftLog = raftLog;
        this.metaStore = metaStore;
        this.stateMachine = stateMachine;
        this.transport = transport;
        this.clock = clock;
        this.electionTimer = new ElectionTimer(config.electionTimeoutMinMs(), config.electionTimeoutMaxMs(), random);

        PersistentState state = metaStore.load();
        this.currentTerm = state.currentTerm();
        this.votedFor = state.votedFor();
        this.durableIndex = raftLog.lastIndex();
        long now = clock.millis();
        this.lastSyncAt = now;
        electionTimer.reset(now);
        log.info("starting node={} term={} votedFor={} lastIndex={}", id, currentTerm, votedFor, raftLog.lastIndex());
    }

    // ---------------------------------------------------------------- inputs

    public void handle(Envelope envelope) {
        RaftMessage message = envelope.message();
        if (message.term() > currentTerm) {
            stepDown(message.term());
        }
        switch (message) {
            case RequestVote m -> onRequestVote(envelope, m);
            case RequestVoteReply m -> onRequestVoteReply(envelope.from(), m);
            case AppendEntries m -> onAppendEntries(envelope, m);
            case AppendEntriesReply m -> onAppendEntriesReply(envelope, m);
        }
    }

    /**
     * Appends a command if this node is the leader. The callback fires from {@link #flush()} once
     * the entry is applied, or when it can no longer be.
     */
    public void propose(byte[] command, Consumer<Outcome> callback) {
        if (role != Role.LEADER) {
            callback.accept(new Outcome.NotLeader(leaderId));
            return;
        }
        long index = raftLog.lastIndex() + 1;
        appendLocal(new LogEntry(currentTerm, index, command));
        proposals.put(index, new Proposal(currentTerm, callback));
        replicationPending = true;
    }

    /**
     * Linearizable read without a log write (ReadIndex, Raft thesis section 6.4). The query runs on
     * this thread once leadership has been confirmed by a majority and the state machine has caught
     * up to the commit index observed when the read arrived.
     */
    public void read(Supplier<byte[]> query, Consumer<Outcome> callback) {
        if (role != Role.LEADER) {
            callback.accept(new Outcome.NotLeader(leaderId));
            return;
        }
        reads.add(new PendingRead(query, callback));
    }

    /** Drives timers. Call every few milliseconds. */
    public void tick() {
        long now = clock.millis();
        if (role == Role.LEADER) {
            // A leader cut off from the majority must stop acting as one; otherwise clients that
            // can still reach it would wait on it forever.
            if (!tracker.hasQuorumContact(now, config.electionTimeoutMaxMs(), majority)) {
                log.warn("node={} term={} lost contact with a majority, stepping down", id, currentTerm);
                becomeFollower(now);
                return;
            }
            if (now >= nextHeartbeatAt) {
                broadcastAppend(now);
            }
        } else if (electionTimer.expired(now)) {
            startElection(now);
        }
    }

    /** Persists, advances the commit index, applies entries, completes callbacks, then sends. */
    public void flush() {
        long now = clock.millis();
        if (logDirty && (!config.bugs().ackBeforeFsync() || now - lastSyncAt >= LAZY_SYNC_MS)) {
            raftLog.sync();
            logDirty = false;
            lastSyncAt = now;
            durableIndex = raftLog.lastIndex();
        }
        if (role == Role.LEADER) {
            if (replicationPending) {
                replicationPending = false;
                long last = raftLog.lastIndex();
                for (int peer : tracker.peerIds()) {
                    Progress p = tracker.get(peer);
                    boolean idle = !p.inflight || now - p.sentAt >= config.rpcTimeoutMs();
                    if (idle && p.nextIndex <= last) {
                        sendAppend(peer, now);
                    }
                }
            }
            advanceCommitIndex();
        }
        applyCommitted();
        serveReads(now);
        if (!outbox.isEmpty()) {
            for (Envelope e : outbox) {
                transport.send(e);
            }
            outbox.clear();
        }
    }

    // ---------------------------------------------------------------- RequestVote

    private void onRequestVote(Envelope envelope, RequestVote m) {
        boolean logOk = m.lastLogTerm() > raftLog.lastTerm()
                || (m.lastLogTerm() == raftLog.lastTerm() && m.lastLogIndex() >= raftLog.lastIndex());
        boolean grant = m.term() == currentTerm
                && (votedFor == NONE || votedFor == m.candidateId())
                && logOk;
        if (grant) {
            votedFor = m.candidateId();
            persistState();
            electionTimer.reset(clock.millis());
            log.debug("node={} term={} voted for {}", id, currentTerm, m.candidateId());
        }
        reply(envelope, new RequestVoteReply(currentTerm, grant));
    }

    private void onRequestVoteReply(int from, RequestVoteReply m) {
        if (role != Role.CANDIDATE || m.term() != currentTerm || !m.voteGranted()) {
            return;
        }
        votes.add(from);
        if (votes.size() >= majority) {
            becomeLeader(clock.millis());
        }
    }

    // ---------------------------------------------------------------- AppendEntries

    private void onAppendEntries(Envelope envelope, AppendEntries m) {
        if (m.term() < currentTerm) {
            reply(envelope, AppendEntriesReply.conflict(currentTerm, 0, 0));
            return;
        }
        if (role == Role.LEADER) {
            // Two leaders in one term means election safety is already broken (only possible with
            // a planted bug). Refuse rather than corrupt the log further; the checker reports it.
            log.error("node={} term={} got AppendEntries from another leader {}", id, currentTerm, m.leaderId());
            reply(envelope, AppendEntriesReply.conflict(currentTerm, 0, 0));
            return;
        }
        if (role == Role.CANDIDATE) {
            becomeFollower(clock.millis());
        }
        leaderId = m.leaderId();
        electionTimer.reset(clock.millis());

        long prev = m.prevLogIndex();
        long last = raftLog.lastIndex();
        if (prev > last) {
            reply(envelope, AppendEntriesReply.conflict(currentTerm, 0, last + 1));
            return;
        }
        long prevTerm = raftLog.term(prev);
        if (prevTerm != m.prevLogTerm()) {
            long first = prev;
            while (first > 1 && raftLog.term(first - 1) == prevTerm) {
                first--;
            }
            reply(envelope, AppendEntriesReply.conflict(currentTerm, prevTerm, first));
            return;
        }

        // Skip entries we already have; truncate only on a real conflict. Truncating on every
        // AppendEntries would let a delayed, shorter message erase entries we already acked.
        List<LogEntry> entries = m.entries();
        int i = 0;
        for (; i < entries.size(); i++) {
            LogEntry e = entries.get(i);
            if (e.index() > raftLog.lastIndex()) {
                break;
            }
            if (raftLog.term(e.index()) != e.term()) {
                if (e.index() <= commitIndex) {
                    throw new IllegalStateException("node " + id + " asked to overwrite committed index "
                            + e.index() + " (commitIndex " + commitIndex + ")");
                }
                raftLog.truncateFrom(e.index());
                durableIndex = Math.min(durableIndex, e.index() - 1);
                logDirty = true;
                break;
            }
        }
        if (i < entries.size()) {
            raftLog.append(entries.subList(i, entries.size()));
            logDirty = true;
        }

        long lastNew = prev + entries.size();
        if (m.leaderCommit() > commitIndex) {
            commitIndex = Math.max(commitIndex, Math.min(m.leaderCommit(), lastNew));
        }
        reply(envelope, AppendEntriesReply.success(currentTerm, lastNew));
    }

    private void onAppendEntriesReply(Envelope envelope, AppendEntriesReply m) {
        if (role != Role.LEADER || m.term() != currentTerm) {
            return;
        }
        int from = envelope.from();
        Progress p = tracker.get(from);
        long now = clock.millis();
        p.lastContact = now;
        p.ackedRound = Math.max(p.ackedRound, envelope.rpcId());
        if (m.success()) {
            tracker.onSuccess(from, m.matchIndex());
            // Heartbeat replies (and stale duplicates) do not complete the outstanding request;
            // if they did, every heartbeat would start another send-reply-send chain.
            if (m.matchIndex() >= p.inflightUpTo) {
                p.inflight = false;
            }
            advanceCommitIndex();
        } else {
            tracker.onConflict(from, m.conflictTerm(), m.conflictIndex(), raftLog);
            p.inflight = false;
        }
        if (!p.inflight && p.nextIndex <= raftLog.lastIndex()) {
            sendAppend(from, now);
        }
    }

    // ---------------------------------------------------------------- role transitions

    /** Adopts a newer term. Persisted before anything is sent, since flush runs after this. */
    private void stepDown(long term) {
        currentTerm = term;
        votedFor = NONE;
        leaderId = NONE;
        persistState();
        if (role != Role.FOLLOWER) {
            becomeFollower(clock.millis());
        }
    }

    private void becomeFollower(long now) {
        Role previous = role;
        role = Role.FOLLOWER;
        votes.clear();
        if (previous == Role.LEADER) {
            leaderId = NONE;
            tracker = null;
            // Entries we proposed may still commit under the next leader; we cannot tell.
            proposals.values().forEach(p -> p.callback().accept(new Outcome.Unknown()));
            proposals.clear();
            reads.forEach(r -> r.callback.accept(new Outcome.NotLeader(NONE)));
            reads.clear();
            // The election timer was not running while we led.
            electionTimer.reset(now);
        }
        log.info("node={} term={} role=FOLLOWER (was {})", id, currentTerm, previous);
    }

    private void startElection(long now) {
        currentTerm++;
        role = Role.CANDIDATE;
        votedFor = id;
        leaderId = NONE;
        persistState();
        votes.clear();
        votes.add(id);
        electionTimer.reset(now);
        log.info("node={} term={} role=CANDIDATE lastIndex={} lastTerm={}",
                id, currentTerm, raftLog.lastIndex(), raftLog.lastTerm());
        if (votes.size() >= majority) {
            becomeLeader(now);
            return;
        }
        RequestVote request = new RequestVote(currentTerm, id, raftLog.lastIndex(), raftLog.lastTerm());
        for (int peer : config.peerIds()) {
            outbox.add(new Envelope(id, peer, 0, request));
        }
    }

    private void becomeLeader(long now) {
        role = Role.LEADER;
        leaderId = id;
        votes.clear();
        tracker = new ReplicationTracker(config.peerIds(), raftLog.lastIndex(), now);
        // Entries from earlier terms can only be committed indirectly (Figure 8), so put an entry
        // from this term into the log right away.
        appendLocal(LogEntry.noop(currentTerm, raftLog.lastIndex() + 1));
        log.info("node={} term={} role=LEADER lastIndex={}", id, currentTerm, raftLog.lastIndex());
        broadcastAppend(now);
    }

    // ---------------------------------------------------------------- replication

    private void appendLocal(LogEntry entry) {
        raftLog.append(List.of(entry));
        logDirty = true;
    }

    /** Heartbeat to every follower: new entries if the pipe is free, otherwise an empty probe. */
    private void broadcastAppend(long now) {
        for (int peer : tracker.peerIds()) {
            Progress p = tracker.get(peer);
            if (!p.inflight || now - p.sentAt >= config.rpcTimeoutMs()) {
                sendAppend(peer, now);
            } else {
                sendHeartbeat(peer);
            }
        }
        nextHeartbeatAt = now + config.heartbeatMs();
    }

    private void sendAppend(int peer, long now) {
        Progress p = tracker.get(peer);
        long prev = p.nextIndex - 1;
        long last = raftLog.lastIndex();
        List<LogEntry> entries = p.nextIndex <= last
                ? raftLog.slice(p.nextIndex, Math.min(last + 1, p.nextIndex + config.maxEntriesPerAppend()))
                : List.of();
        AppendEntries request = new AppendEntries(currentTerm, id, prev, raftLog.term(prev), entries, commitIndex);
        outbox.add(new Envelope(id, peer, round, request));
        p.inflight = true;
        p.inflightUpTo = prev + entries.size();
        p.sentAt = now;
    }

    /** Entry-free AppendEntries anchored at the follower's known match point; always consistent. */
    private void sendHeartbeat(int peer) {
        Progress p = tracker.get(peer);
        AppendEntries request = new AppendEntries(currentTerm, id, p.matchIndex, raftLog.term(p.matchIndex), List.of(), commitIndex);
        outbox.add(new Envelope(id, peer, round, request));
    }

    private void advanceCommitIndex() {
        long selfMatch = config.bugs().ackBeforeFsync() ? raftLog.lastIndex() : durableIndex;
        long n = tracker.quorumMatchIndex(selfMatch, majority);
        if (n <= commitIndex) {
            return;
        }
        // Figure 8: a leader may only commit by counting replicas for entries of its own term.
        // Earlier entries become committed indirectly, as a prefix of such an entry.
        if (raftLog.term(n) == currentTerm || config.bugs().commitPriorTermByCounting()) {
            commitIndex = n;
        }
    }

    private void applyCommitted() {
        while (lastApplied < commitIndex) {
            LogEntry entry = raftLog.get(lastApplied + 1);
            lastApplied = entry.index();
            byte[] result = entry.isNoop() ? null : stateMachine.apply(entry);
            Proposal proposal = proposals.remove(entry.index());
            if (proposal != null) {
                proposal.callback().accept(proposal.term() == entry.term()
                        ? new Outcome.Committed(result)
                        : new Outcome.NotLeader(leaderId));
            }
        }
    }

    private void serveReads(long now) {
        if (reads.isEmpty() || role != Role.LEADER) {
            return;
        }
        // Until an entry from this term is committed the leader does not know the latest commit
        // index; the no-op appended on election takes care of that within one round trip.
        if (raftLog.term(commitIndex) == currentTerm) {
            boolean startRound = false;
            for (PendingRead r : reads) {
                if (r.readIndex < 0) {
                    r.readIndex = commitIndex;
                    r.round = round + 1;
                    startRound = true;
                }
            }
            if (startRound) {
                round++;
                broadcastAppend(now);
            }
        }
        long confirmed = tracker.quorumRound(majority);
        while (!reads.isEmpty()) {
            PendingRead r = reads.peek();
            if (r.readIndex < 0 || r.round > confirmed || r.readIndex > lastApplied) {
                break;
            }
            reads.poll();
            r.callback.accept(new Outcome.Committed(r.query.get()));
        }
    }

    // ---------------------------------------------------------------- helpers

    private void persistState() {
        int vote = config.bugs().skipVotePersistence() ? NONE : votedFor;
        metaStore.save(new PersistentState(currentTerm, vote));
    }

    private void reply(Envelope request, RaftMessage message) {
        outbox.add(new Envelope(id, request.from(), request.rpcId(), message));
    }

    // ---------------------------------------------------------------- introspection

    public int id() {
        return id;
    }

    public Role role() {
        return role;
    }

    public long currentTerm() {
        return currentTerm;
    }

    public int leaderId() {
        return leaderId;
    }

    public long commitIndex() {
        return commitIndex;
    }

    public long lastApplied() {
        return lastApplied;
    }

    /** Read-only access for tests and invariant checks. Do not mutate. */
    public RaftLog log() {
        return raftLog;
    }

    public NodeStatus status() {
        return new NodeStatus(id, role, currentTerm, leaderId, commitIndex, lastApplied, raftLog.lastIndex());
    }
}
