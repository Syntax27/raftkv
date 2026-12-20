package dev.pratham.raftkv.harness.sim;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

/**
 * Injects one fault at a time: wait 1-3 s, apply a random fault, heal it after 1-5 s, repeat.
 * Everything is drawn from the cluster's seeded random, so the schedule is part of the replay.
 */
public final class Nemesis {

    public enum Fault {
        KILL_LEADER,
        KILL_RANDOM,
        RESTART,
        POWER_LOSS,
        PARTITION_MAJORITY_MINORITY,
        PARTITION_ISOLATE_LEADER,
        PARTITION_BRIDGE,
        PARTITION_ONE_WAY,
        DROP_MESSAGES,
        DELAY_MESSAGES,
        DUPLICATE_MESSAGES,
        PAUSE
    }

    public static final Set<Fault> ALL = EnumSet.allOf(Fault.class);

    private final SimCluster cluster;
    private final Random random;
    private final List<Fault> faults;
    private final long minGapMs;
    private final long maxGapMs;
    private final List<String> timeline = new ArrayList<>();
    private Runnable heal;
    private boolean stopped;

    public Nemesis(SimCluster cluster, Set<Fault> faults) {
        this(cluster, faults, 1_000, 3_000);
    }

    public Nemesis(SimCluster cluster, Set<Fault> faults, long minGapMs, long maxGapMs) {
        this.cluster = cluster;
        this.random = cluster.random();
        this.faults = new ArrayList<>(new TreeSet<>(faults));
        this.minGapMs = minGapMs;
        this.maxGapMs = maxGapMs;
    }

    public void start() {
        cluster.schedule(between(minGapMs, maxGapMs), this::inject);
    }

    /** Heals whatever is active and stops injecting. */
    public void stop() {
        stopped = true;
        if (heal != null) {
            heal.run();
            heal = null;
            record("heal (stop)");
        }
    }

    public List<String> timeline() {
        return timeline;
    }

    private void inject() {
        if (stopped) {
            return;
        }
        Fault fault = faults.get(random.nextInt(faults.size()));
        heal = apply(fault);
        cluster.schedule(between(1_000, 5_000), () -> {
            if (stopped || heal == null) {
                return;
            }
            heal.run();
            heal = null;
            record("heal");
            cluster.schedule(between(minGapMs, maxGapMs), this::inject);
        });
    }

    private Runnable apply(Fault fault) {
        SimTransport net = cluster.network();
        List<Integer> ids = new ArrayList<>(cluster.ids());
        int victim = ids.get(random.nextInt(ids.size()));
        int leader = cluster.leader().orElse(victim);
        switch (fault) {
            case KILL_LEADER, KILL_RANDOM -> {
                int node = fault == Fault.KILL_LEADER ? leader : victim;
                cluster.crash(node);
                record(fault + " node " + node);
                return () -> cluster.restart(node);
            }
            case RESTART -> {
                cluster.crash(victim);
                long downMs = between(0, 200);
                cluster.schedule(downMs, () -> cluster.restart(victim));
                record("RESTART node " + victim + " after " + downMs + " ms");
                return () -> {};
            }
            case POWER_LOSS -> {
                ids.forEach(cluster::crash);
                record("POWER_LOSS all nodes");
                return () -> ids.forEach(cluster::restart);
            }
            case PARTITION_MAJORITY_MINORITY -> {
                shuffle(ids);
                int minority = (ids.size() - 1) / 2;
                Set<Integer> small = new TreeSet<>(ids.subList(0, minority));
                Set<Integer> large = new TreeSet<>(ids.subList(minority, ids.size()));
                net.partition(List.of(small, large));
                record(fault + " " + small + " | " + large);
                return net::heal;
            }
            case PARTITION_ISOLATE_LEADER -> {
                net.isolate(leader);
                record(fault + " node " + leader);
                return net::heal;
            }
            case PARTITION_BRIDGE -> {
                // a - bridge - b: the bridge sees both sides, the sides do not see each other.
                shuffle(ids);
                int bridge = ids.getFirst();
                List<Integer> rest = ids.subList(1, ids.size());
                List<Integer> left = rest.subList(0, rest.size() / 2);
                List<Integer> right = rest.subList(rest.size() / 2, rest.size());
                net.partition(List.of(new TreeSet<>(left), new TreeSet<>(right)));
                record(fault + " " + left + " <- " + bridge + " -> " + right);
                return net::heal;
            }
            case PARTITION_ONE_WAY -> {
                int to = ids.get(random.nextInt(ids.size()));
                int from = leader == to ? ids.get((ids.indexOf(to) + 1) % ids.size()) : leader;
                net.blockOneWay(from, to);
                record(fault + " " + from + " -/-> " + to);
                return net::heal;
            }
            case DROP_MESSAGES -> {
                double p = 0.1 + random.nextDouble() * 0.4;
                net.setDropRate(p);
                record(String.format("%s p=%.2f", fault, p));
                return net::heal;
            }
            case DELAY_MESSAGES -> {
                int ms = (int) between(10, 100);
                net.setExtraDelayMs(ms);
                record(fault + " +" + ms + " ms");
                return net::heal;
            }
            case DUPLICATE_MESSAGES -> {
                net.setDuplicateRate(0.3);
                net.setExtraDelayMs((int) between(0, 20));
                record(fault + " p=0.3");
                return net::heal;
            }
            case PAUSE -> {
                int node = random.nextBoolean() ? leader : victim;
                cluster.pause(node);
                record(fault + " node " + node);
                return () -> cluster.resume(node);
            }
        }
        throw new AssertionError(fault);
    }

    private void record(String event) {
        timeline.add("t=" + cluster.now() + " " + event);
    }

    private long between(long min, long max) {
        return min + (long) (random.nextDouble() * (max - min + 1));
    }

    private void shuffle(List<Integer> ids) {
        for (int i = ids.size() - 1; i > 0; i--) {
            int j = random.nextInt(i + 1);
            int t = ids.get(i);
            ids.set(i, ids.get(j));
            ids.set(j, t);
        }
    }
}
