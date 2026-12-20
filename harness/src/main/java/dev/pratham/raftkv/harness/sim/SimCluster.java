package dev.pratham.raftkv.harness.sim;

import dev.pratham.raftkv.kv.Command;
import dev.pratham.raftkv.kv.KvService;
import dev.pratham.raftkv.kv.KvService.ReadMode;
import dev.pratham.raftkv.kv.KvStateMachine;
import dev.pratham.raftkv.kv.Response;
import dev.pratham.raftkv.raft.PlantedBugs;
import dev.pratham.raftkv.raft.RaftConfig;
import dev.pratham.raftkv.raft.RaftNode;
import dev.pratham.raftkv.raft.Role;
import dev.pratham.raftkv.raft.storage.MemoryMetaStore;
import dev.pratham.raftkv.raft.storage.MemoryRaftLog;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Runs a whole cluster inside one thread on a virtual clock. Every source of nondeterminism (time,
 * message delays, drops, election timeouts, crash recovery) comes from one seeded {@link Random},
 * so a failing seed replays exactly.
 *
 * <p>Each node keeps its in-memory "disk" ({@link MemoryRaftLog}, {@link MemoryMetaStore}) across
 * crashes; everything else is thrown away and rebuilt on restart, including the state machine,
 * which is rebuilt from the log as the commit index is relearned.
 */
public final class SimCluster {

    public static final long TICK_MS = 5;

    public record Options(
            int nodes,
            ReadMode readMode,
            PlantedBugs bugs,
            int electionMinMs,
            int electionMaxMs,
            int heartbeatMs,
            int maxEntriesPerAppend,
            int minDelayMs,
            int maxDelayMs) {

        public static Options defaults() {
            return new Options(3, ReadMode.LOG, PlantedBugs.NONE, 150, 300, 50, 64, 1, 5);
        }

        public Options withNodes(int n) {
            return new Options(n, readMode, bugs, electionMinMs, electionMaxMs, heartbeatMs, maxEntriesPerAppend, minDelayMs, maxDelayMs);
        }

        public Options withReadMode(ReadMode mode) {
            return new Options(nodes, mode, bugs, electionMinMs, electionMaxMs, heartbeatMs, maxEntriesPerAppend, minDelayMs, maxDelayMs);
        }

        public Options withBugs(PlantedBugs planted) {
            return new Options(nodes, readMode, planted, electionMinMs, electionMaxMs, heartbeatMs, maxEntriesPerAppend, minDelayMs, maxDelayMs);
        }

        public Options withMaxEntriesPerAppend(int max) {
            return new Options(nodes, readMode, bugs, electionMinMs, electionMaxMs, heartbeatMs, max, minDelayMs, maxDelayMs);
        }
    }

    /** Thrown out of {@link #run} when a node fails an assertion or an invariant breaks. */
    public static final class SimulationFailure extends RuntimeException {
        SimulationFailure(String message, Throwable cause) {
            super(message, cause);
        }
    }

    final class SimNode {
        final int id;
        final MemoryRaftLog log = new MemoryRaftLog();
        final MemoryMetaStore meta = new MemoryMetaStore();
        RaftNode raft;
        KvStateMachine stateMachine;
        KvService service;
        boolean up;
        boolean paused;
        int incarnation;
        final List<Runnable> deferred = new ArrayList<>();

        SimNode(int id) {
            this.id = id;
        }
    }

    private record Scheduled(long at, long seq, Runnable action) implements Comparable<Scheduled> {
        @Override
        public int compareTo(Scheduled o) {
            int c = Long.compare(at, o.at);
            return c != 0 ? c : Long.compare(seq, o.seq);
        }
    }

    private final Options options;
    private final Random random;
    private final PriorityQueue<Scheduled> queue = new PriorityQueue<>();
    private final Map<Integer, SimNode> nodes = new TreeMap<>();
    private final SimTransport network;
    private final InvariantChecker invariants = new InvariantChecker();
    private long now;
    private long seq;
    private long nextLogMatchingCheck = 1_000;

    public SimCluster(long seed, Options options) {
        this.options = options;
        this.random = new Random(seed);
        this.network = new SimTransport(this, random, options.minDelayMs(), options.maxDelayMs());
        for (int id = 1; id <= options.nodes(); id++) {
            nodes.put(id, new SimNode(id));
        }
    }

    public void start() {
        for (int id : nodes.keySet()) {
            boot(nodes.get(id));
        }
    }

    // ---------------------------------------------------------------- event loop

    public long now() {
        return now;
    }

    public Random random() {
        return random;
    }

    public SimTransport network() {
        return network;
    }

    public Options options() {
        return options;
    }

    public void schedule(long delayMs, Runnable action) {
        queue.add(new Scheduled(now + delayMs, seq++, action));
    }

    /** Runs all events up to {@code now + ms}. */
    public void run(long ms) {
        long until = now + ms;
        while (!queue.isEmpty() && queue.peek().at() <= until) {
            runNext();
        }
        now = until;
    }

    /** Runs until {@code condition} holds (checked after every event) or {@code maxMs} pass. */
    public boolean runUntil(BooleanSupplier condition, long maxMs) {
        long until = now + maxMs;
        while (!condition.getAsBoolean()) {
            if (queue.isEmpty() || queue.peek().at() > until) {
                now = until;
                return condition.getAsBoolean();
            }
            runNext();
        }
        return true;
    }

    private void runNext() {
        Scheduled s = queue.poll();
        now = s.at();
        s.action().run();
        if (now >= nextLogMatchingCheck) {
            nextLogMatchingCheck = now + 1_000;
            invariants.checkLogMatching(upNodes());
        }
        if (!invariants.violations().isEmpty()) {
            throw new SimulationFailure(invariants.violations().getFirst(), null);
        }
    }

    /** Runs {@code action} as one step of node {@code n}, followed by a flush and invariant checks. */
    void step(SimNode n, Runnable action) {
        if (!n.up) {
            return;
        }
        if (n.paused) {
            n.deferred.add(action);
            return;
        }
        long appliedBefore = n.raft.lastApplied();
        try {
            action.run();
            n.raft.flush();
        } catch (RuntimeException e) {
            throw new SimulationFailure("t=" + now + " node " + n.id + " threw: " + e, e);
        }
        invariants.afterStep(n.id, n.raft, appliedBefore);
    }

    // ---------------------------------------------------------------- node lifecycle

    private void boot(SimNode n) {
        List<Integer> peers = nodes.keySet().stream().filter(i -> i != n.id).toList();
        RaftConfig config = new RaftConfig(n.id, peers, options.electionMinMs(), options.electionMaxMs(),
                options.heartbeatMs(), 100, options.maxEntriesPerAppend(), options.bugs());
        n.stateMachine = new KvStateMachine();
        n.raft = new RaftNode(config, n.log, n.meta, n.stateMachine, network.endpoint(n.id), this::now,
                new Random(random.nextLong()));
        n.service = new KvService(n.raft, n.stateMachine, options.readMode());
        n.up = true;
        n.paused = false;
        n.deferred.clear();
        n.incarnation++;
        invariants.onRestart(n.id);
        int incarnation = n.incarnation;
        // Stagger ticks so the nodes are not in lockstep.
        schedule(1 + random.nextInt((int) TICK_MS), () -> tick(n, incarnation));
    }

    private void tick(SimNode n, int incarnation) {
        if (n.incarnation != incarnation || !n.up) {
            return;
        }
        if (!n.paused) {
            step(n, n.raft::tick);
        }
        schedule(TICK_MS, () -> tick(n, incarnation));
    }

    /** Kills the node. Unsynced writes are lost, except a random prefix the OS happened to flush. */
    public void crash(int id) {
        SimNode n = nodes.get(id);
        if (!n.up) {
            return;
        }
        n.up = false;
        n.paused = false;
        n.deferred.clear();
        n.log.crash(random);
        n.raft = null;
        n.service = null;
        n.stateMachine = null;
    }

    public void restart(int id) {
        SimNode n = nodes.get(id);
        if (!n.up) {
            boot(n);
        }
    }

    /** Freezes the node, like a long GC pause: no ticks, inbound messages queue up. */
    public void pause(int id) {
        SimNode n = nodes.get(id);
        if (n.up) {
            n.paused = true;
        }
    }

    public void resume(int id) {
        SimNode n = nodes.get(id);
        if (!n.up || !n.paused) {
            return;
        }
        n.paused = false;
        List<Runnable> backlog = new ArrayList<>(n.deferred);
        n.deferred.clear();
        for (Runnable r : backlog) {
            step(n, r);
        }
    }

    // ---------------------------------------------------------------- clients

    /**
     * Sends a client command to a node. Clients sit outside the Raft network, so partitions do not
     * apply, but they still see delay, crashed nodes and paused nodes.
     */
    public void clientRequest(int nodeId, Command command, Consumer<Response> reply) {
        schedule(network.delay(), () -> {
            SimNode n = nodes.get(nodeId);
            // If the node crashes before answering, the callback is simply never called and the
            // client times out, exactly as with a real process.
            step(n, () -> n.service.submit(command, response -> schedule(network.delay(), () -> reply.accept(response))));
        });
    }

    // ---------------------------------------------------------------- inspection

    public Collection<Integer> ids() {
        return nodes.keySet();
    }

    public boolean isUp(int id) {
        return nodes.get(id).up;
    }

    public boolean isPaused(int id) {
        return nodes.get(id).paused;
    }

    /** The node, or null while it is down. */
    public RaftNode raft(int id) {
        return nodes.get(id).raft;
    }

    public MemoryRaftLog disk(int id) {
        return nodes.get(id).log;
    }

    /** The leader with the highest term among running, unpaused nodes. */
    public Optional<Integer> leader() {
        int best = -1;
        long bestTerm = -1;
        for (SimNode n : nodes.values()) {
            if (n.up && !n.paused && n.raft.role() == Role.LEADER && n.raft.currentTerm() > bestTerm) {
                best = n.id;
                bestTerm = n.raft.currentTerm();
            }
        }
        return best < 0 ? Optional.empty() : Optional.of(best);
    }

    public long leaderCount() {
        return nodes.values().stream().filter(n -> n.up && !n.paused && n.raft.role() == Role.LEADER).count();
    }

    List<SimNode> upNodes() {
        return nodes.values().stream().filter(n -> n.up).toList();
    }

    public InvariantChecker invariants() {
        return invariants;
    }

    /** Runs the log matching check now, on every running node. */
    public void checkLogMatching() {
        invariants.checkLogMatching(upNodes());
        if (!invariants.violations().isEmpty()) {
            throw new SimulationFailure(invariants.violations().getFirst(), null);
        }
    }
}
