package dev.pratham.raftkv.raft;

import dev.pratham.raftkv.raft.message.Envelope;
import dev.pratham.raftkv.raft.message.RaftMessage;
import dev.pratham.raftkv.raft.storage.MemoryMetaStore;
import dev.pratham.raftkv.raft.storage.PersistentState;
import dev.pratham.raftkv.raft.storage.MemoryRaftLog;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/** A single RaftNode driven by hand: manual clock, captured outbound messages. */
final class TestNode {

    long now = 1_000;
    final MemoryRaftLog log = new MemoryRaftLog();
    final MemoryMetaStore meta = new MemoryMetaStore();
    final List<Envelope> sent = new ArrayList<>();
    final List<LogEntry> applied = new ArrayList<>();
    final RaftNode node;

    TestNode(int id, List<Integer> peers) {
        this(RaftConfig.of(id, peers));
    }

    TestNode(RaftConfig config) {
        this(config, null);
    }

    TestNode(RaftConfig config, List<LogEntry> existing) {
        this(config, existing, PersistentState.INITIAL);
    }

    /** Builds a node over existing durable state, as after a restart. */
    TestNode(RaftConfig config, List<LogEntry> existing, PersistentState state) {
        meta.save(state);
        if (existing != null) {
            log.append(existing);
            log.sync();
        }
        StateMachine sm = entry -> {
            applied.add(entry);
            return ("applied-" + entry.index()).getBytes(StandardCharsets.UTF_8);
        };
        node = new RaftNode(config, log, meta, sm, sent::add, () -> now, new Random(7));
    }

    void receive(int from, RaftMessage message) {
        receive(from, 0, message);
    }

    void receive(int from, long rpcId, RaftMessage message) {
        node.handle(new Envelope(from, node.id(), rpcId, message));
        node.flush();
    }

    void advance(long ms) {
        for (long i = 0; i < ms; i += 5) {
            now += 5;
            node.tick();
            node.flush();
        }
    }

    /** Ticks until the election timer fires and the node becomes a candidate. */
    void expireElectionTimer() {
        for (int i = 0; i < 200 && node.role() != Role.CANDIDATE; i++) {
            now += 5;
            node.tick();
            node.flush();
        }
        if (node.role() != Role.CANDIDATE) {
            throw new AssertionError("election timer never fired");
        }
    }

    <T extends RaftMessage> List<T> drain(Class<T> type) {
        List<T> out = new ArrayList<>();
        for (Envelope e : sent) {
            if (type.isInstance(e.message())) {
                out.add(type.cast(e.message()));
            }
        }
        sent.clear();
        return out;
    }

    <T extends RaftMessage> T last(Class<T> type) {
        List<T> all = drain(type);
        if (all.isEmpty()) {
            throw new AssertionError("no " + type.getSimpleName() + " sent");
        }
        return all.getLast();
    }

    static LogEntry entry(long term, long index) {
        return new LogEntry(term, index, ("cmd-" + term + "-" + index).getBytes(StandardCharsets.UTF_8));
    }

    static byte[] command(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
