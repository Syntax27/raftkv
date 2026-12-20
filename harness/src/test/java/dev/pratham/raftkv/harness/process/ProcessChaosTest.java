package dev.pratham.raftkv.harness.process;

import static org.assertj.core.api.Assertions.assertThat;

import dev.pratham.raftkv.client.IndeterminateException;
import dev.pratham.raftkv.client.KvClient;
import dev.pratham.raftkv.client.KvException;
import dev.pratham.raftkv.harness.check.Checker;
import dev.pratham.raftkv.harness.check.History;
import dev.pratham.raftkv.harness.check.History.Kind;
import dev.pratham.raftkv.harness.check.History.Op;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The chaos run against real processes: 3 JVMs, real TCP through partition proxies, real fsync,
 * real {@code kill -9}. Default 10 minutes; {@code -Dprocess.durationMs=N} to change.
 *
 * <pre>./gradlew :harness:processChaosTest</pre>
 */
@Tag("process")
class ProcessChaosTest {

    private static final int CLIENTS = 5;
    private static final int KEYS = 10;

    @TempDir
    Path dir;

    @Test
    void noLostWritesAndLinearizableUnderRealFaults() throws Exception {
        long duration = Long.getLong("process.durationMs", 600_000);
        long seed = Long.getLong("seed", System.nanoTime());
        Random random = new Random(seed);
        History history = new History(System::nanoTime);
        List<String> timeline = new ArrayList<>();

        try (ProcessCluster cluster = new ProcessCluster(3, dir, List.of())) {
            cluster.start();
            cluster.awaitUp(Duration.ofSeconds(30));
            cluster.awaitLeader(Duration.ofSeconds(10));

            AtomicBoolean running = new AtomicBoolean(true);
            List<Thread> clients = new ArrayList<>();
            for (int p = 0; p < CLIENTS; p++) {
                int process = p;
                long clientSeed = random.nextLong();
                clients.add(Thread.ofPlatform().name("client-" + p).start(
                        () -> workload(cluster, history, process, new Random(clientSeed), running)));
            }

            long end = System.currentTimeMillis() + duration;
            long started = System.currentTimeMillis();
            while (System.currentTimeMillis() < end) {
                Thread.sleep(1_000 + random.nextInt(2_000));
                Runnable heal = injectFault(cluster, random, timeline, started);
                Thread.sleep(1_000 + random.nextInt(4_000));
                heal.run();
                timeline.add(at(started) + " heal");
            }

            running.set(false);
            for (Thread t : clients) {
                t.join();
            }
            cluster.heal();
            for (int id : cluster.ids()) {
                cluster.restart(id);
            }
            cluster.awaitUp(Duration.ofSeconds(30));
            cluster.awaitLeader(Duration.ofSeconds(10));

            Map<String, Op> finalReads = new TreeMap<>();
            try (KvClient kv = KvClient.connect(cluster.clientAddresses(), Duration.ofSeconds(1), Duration.ofSeconds(30))) {
                for (int k = 0; k < KEYS; k++) {
                    String key = "k" + k;
                    Op op = history.invoke(CLIENTS, Kind.GET, key, null);
                    Optional<byte[]> v = kv.get(key);
                    history.okRead(op, v.map(bytes -> new String(bytes, StandardCharsets.UTF_8)).orElse(null));
                    finalReads.put(key, op);
                }
            }

            List<String> violations = Checker.check(history, finalReads);
            String summary = "seed " + seed + ": " + history.count(History.Status.OK) + " ops ok, "
                    + history.count(History.Status.INFO) + " indeterminate, " + timeline.size() / 2 + " faults\n  "
                    + String.join("\n  ", timeline);
            System.out.println(summary);
            assertThat(violations).as(summary).isEmpty();
            assertThat(history.count(History.Status.OK)).isGreaterThan(duration / 100);
        }
    }

    private static String at(long started) {
        return String.format("t=%6.1fs", (System.currentTimeMillis() - started) / 1000.0);
    }

    private static Runnable injectFault(ProcessCluster cluster, Random random, List<String> timeline, long started) {
        List<Integer> ids = new ArrayList<>(cluster.ids());
        int victim = ids.get(random.nextInt(ids.size()));
        int leader = cluster.leader().orElse(victim);
        switch (random.nextInt(7)) {
            case 0 -> {
                cluster.kill(leader);
                timeline.add(at(started) + " kill -9 leader " + leader);
                return () -> cluster.restart(leader);
            }
            case 1 -> {
                cluster.kill(victim);
                timeline.add(at(started) + " kill -9 node " + victim);
                return () -> cluster.restart(victim);
            }
            case 2 -> {
                cluster.kill(victim);
                cluster.restart(victim);
                timeline.add(at(started) + " restart node " + victim);
                return () -> {};
            }
            case 3 -> {
                cluster.isolate(leader);
                timeline.add(at(started) + " isolate leader " + leader);
                return cluster::heal;
            }
            case 4 -> {
                Set<Integer> minority = Set.of(victim);
                Set<Integer> majority = new TreeSet<>(ids);
                majority.remove(victim);
                cluster.partition(List.of(minority, majority));
                timeline.add(at(started) + " partition " + minority + " | " + majority);
                return cluster::heal;
            }
            case 5 -> {
                int other = ids.get((ids.indexOf(victim) + 1) % ids.size());
                cluster.cut(victim, other);
                cluster.cut(other, victim);
                timeline.add(at(started) + " bridge: cut " + victim + " <-> " + other);
                return cluster::heal;
            }
            default -> {
                int to = ids.get((ids.indexOf(leader) + 1) % ids.size());
                cluster.cut(leader, to);
                timeline.add(at(started) + " one-way: " + leader + " -/-> " + to);
                return cluster::heal;
            }
        }
    }

    private static void workload(ProcessCluster cluster, History history, int process, Random random, AtomicBoolean running) {
        int counter = 0;
        try (KvClient kv = KvClient.connect(cluster.clientAddresses(), Duration.ofMillis(500), Duration.ofSeconds(5))) {
            while (running.get()) {
                sleep(random.nextInt(10)); // think time, as in Jepsen workloads; keeps the history checkable
                String key = "k" + random.nextInt(KEYS);
                double r = random.nextDouble();
                Op op;
                try {
                    if (r < 0.45) {
                        String value = "p" + process + "-" + (++counter);
                        op = history.invoke(process, Kind.PUT, key, value);
                        runWrite(history, op, () -> kv.put(key, value.getBytes(StandardCharsets.UTF_8)));
                    } else if (r < 0.9) {
                        op = history.invoke(process, Kind.GET, key, null);
                        try {
                            Optional<byte[]> v = kv.get(key);
                            history.okRead(op, v.map(b -> new String(b, StandardCharsets.UTF_8)).orElse(null));
                        } catch (IndeterminateException e) {
                            history.info(op);
                        }
                    } else {
                        op = history.invoke(process, Kind.DELETE, key, null);
                        runWrite(history, op, () -> kv.delete(key));
                    }
                } catch (KvException e) {
                    throw new AssertionError("unexpected error from cluster", e);
                }
            }
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void runWrite(History history, Op op, Runnable write) {
        try {
            write.run();
            history.ok(op);
        } catch (IndeterminateException e) {
            history.info(op);
        }
    }
}
