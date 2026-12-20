package dev.pratham.raftkv.harness.sim;

import dev.pratham.raftkv.raft.Transport;
import dev.pratham.raftkv.raft.message.Envelope;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

/**
 * Simulated network between nodes. Links are directed, so one-way partitions are possible. Every
 * message gets a random delay, which also reorders them; faults add drops, extra delay and
 * duplicates on top.
 */
public final class SimTransport {

    private final SimCluster cluster;
    private final Random random;
    private final int minDelayMs;
    private final int maxDelayMs;
    private final Set<Long> blocked = new HashSet<>();
    private final Map<Long, Integer> linkDelayMs = new HashMap<>();
    private double dropRate;
    private double duplicateRate;
    private int extraDelayMs;
    private long sent;
    private long delivered;

    SimTransport(SimCluster cluster, Random random, int minDelayMs, int maxDelayMs) {
        this.cluster = cluster;
        this.random = random;
        this.minDelayMs = minDelayMs;
        this.maxDelayMs = maxDelayMs;
    }

    Transport endpoint(int nodeId) {
        return envelope -> {
            if (envelope.from() != nodeId) {
                throw new IllegalStateException("node " + nodeId + " sent as " + envelope.from());
            }
            send(envelope);
        };
    }

    private void send(Envelope e) {
        sent++;
        if (isBlocked(e.from(), e.to()) || random.nextDouble() < dropRate) {
            return;
        }
        long extra = linkDelayMs.getOrDefault(link(e.from(), e.to()), 0);
        cluster.schedule(delay() + extra, () -> deliver(e));
        if (random.nextDouble() < duplicateRate) {
            cluster.schedule(delay() + extra, () -> deliver(e));
        }
    }

    private void deliver(Envelope e) {
        // A partition that starts while a message is in flight still stops it.
        if (isBlocked(e.from(), e.to())) {
            return;
        }
        delivered++;
        SimCluster.SimNode target = cluster.upNodes().stream().filter(n -> n.id == e.to()).findFirst().orElse(null);
        if (target != null) {
            cluster.step(target, () -> target.raft.handle(e));
        }
    }

    long delay() {
        return minDelayMs + random.nextInt(maxDelayMs - minDelayMs + 1) + extraDelayMs;
    }

    // ---------------------------------------------------------------- faults

    public boolean isBlocked(int from, int to) {
        return blocked.contains(link(from, to));
    }

    public void blockOneWay(int from, int to) {
        blocked.add(link(from, to));
    }

    public void block(int a, int b) {
        blockOneWay(a, b);
        blockOneWay(b, a);
    }

    /** Cuts every link between nodes in different groups. */
    public void partition(List<Set<Integer>> groups) {
        for (int i = 0; i < groups.size(); i++) {
            for (int j = 0; j < groups.size(); j++) {
                if (i != j) {
                    for (int a : groups.get(i)) {
                        for (int b : groups.get(j)) {
                            blockOneWay(a, b);
                        }
                    }
                }
            }
        }
    }

    /** Cuts {@code node} off from everyone. */
    public void isolate(int node) {
        for (int other : cluster.ids()) {
            if (other != node) {
                block(node, other);
            }
        }
    }

    /** Adds a fixed delay to one direction of one link. */
    public void setLinkDelay(int from, int to, int ms) {
        linkDelayMs.put(link(from, to), ms);
    }

    public void setDropRate(double p) {
        dropRate = p;
    }

    public void setDuplicateRate(double p) {
        duplicateRate = p;
    }

    public void setExtraDelayMs(int ms) {
        extraDelayMs = ms;
    }

    /** Removes every network fault. */
    public void heal() {
        blocked.clear();
        linkDelayMs.clear();
        dropRate = 0;
        duplicateRate = 0;
        extraDelayMs = 0;
    }

    public long sentCount() {
        return sent;
    }

    public long deliveredCount() {
        return delivered;
    }

    private static long link(int from, int to) {
        return ((long) from << 32) | (to & 0xffffffffL);
    }
}
