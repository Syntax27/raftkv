package dev.pratham.raftkv.harness.sim;

import dev.pratham.raftkv.harness.check.Checker;
import dev.pratham.raftkv.harness.check.History;
import dev.pratham.raftkv.harness.check.History.Kind;
import dev.pratham.raftkv.harness.check.History.Op;
import dev.pratham.raftkv.harness.check.History.Status;
import dev.pratham.raftkv.harness.sim.Nemesis.Fault;
import dev.pratham.raftkv.harness.sim.SimCluster.SimulationFailure;
import dev.pratham.raftkv.kv.KvService.ReadMode;
import dev.pratham.raftkv.raft.PlantedBugs;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

/**
 * One seeded chaos run: start a cluster, run a random read/write workload while the nemesis
 * injects faults, heal everything, read every key one last time, then check the history and the
 * Raft invariants.
 *
 * <p>{@code java ... ChaosRunner <seed> [durationMs]} replays a single seed and prints the report.
 */
public final class ChaosRunner {

    public record Config(
            long seed,
            int nodes,
            long durationMs,
            int clients,
            int keys,
            ReadMode readMode,
            PlantedBugs bugs,
            Set<Fault> faults,
            long faultGapMinMs,
            long faultGapMaxMs) {

        /** 3 nodes, 5 clients, 10 keys, 30 s; even seeds read through the log, odd seeds use ReadIndex. */
        public static Config defaults(long seed) {
            return new Config(seed, 3, 30_000, 5, 10, seed % 2 == 0 ? ReadMode.LOG : ReadMode.READ_INDEX,
                    PlantedBugs.NONE, Nemesis.ALL, 1_000, 3_000);
        }

        public Config withDuration(long ms) {
            return new Config(seed, nodes, ms, clients, keys, readMode, bugs, faults, faultGapMinMs, faultGapMaxMs);
        }

        public Config withNodes(int n) {
            return new Config(seed, n, durationMs, clients, keys, readMode, bugs, faults, faultGapMinMs, faultGapMaxMs);
        }

        public Config withBugs(PlantedBugs planted) {
            return new Config(seed, nodes, durationMs, clients, keys, readMode, planted, faults, faultGapMinMs, faultGapMaxMs);
        }

        public Config withFaults(Set<Fault> f) {
            return new Config(seed, nodes, durationMs, clients, keys, readMode, bugs, f, faultGapMinMs, faultGapMaxMs);
        }

        public Config withFaultGap(long minMs, long maxMs) {
            return new Config(seed, nodes, durationMs, clients, keys, readMode, bugs, faults, minMs, maxMs);
        }
    }

    public record Result(
            Config config,
            List<String> violations,
            List<String> timeline,
            long okOps,
            long infoOps,
            long committedEntries,
            int termsWithLeader) {

        public boolean passed() {
            return violations.isEmpty();
        }

        public String report() {
            StringBuilder sb = new StringBuilder();
            sb.append("seed ").append(config.seed()).append(passed() ? " PASSED" : " FAILED")
                    .append(" (").append(config.nodes()).append(" nodes, ").append(config.readMode())
                    .append(" reads, ").append(config.durationMs()).append(" ms")
                    .append(config.bugs().any() ? ", planted " + config.bugs() : "").append(")\n");
            sb.append("  ").append(okOps).append(" ops ok, ").append(infoOps).append(" indeterminate, ")
                    .append(committedEntries).append(" entries committed, ").append(termsWithLeader).append(" terms with a leader\n");
            for (String v : violations) {
                sb.append("  VIOLATION ").append(v.replace("\n", "\n  ")).append('\n');
            }
            if (!passed()) {
                sb.append("  fault timeline:\n");
                timeline.forEach(t -> sb.append("    ").append(t).append('\n'));
                sb.append("  replay with: ./gradlew :harness:test --tests '*SimChaosTest*' -Dseed=").append(config.seed()).append('\n');
            }
            return sb.toString();
        }
    }

    private ChaosRunner() {}

    public static Result run(Config c) {
        SimCluster.Options options = SimCluster.Options.defaults()
                .withNodes(c.nodes())
                .withReadMode(c.readMode())
                .withBugs(c.bugs());
        SimCluster cluster = new SimCluster(c.seed(), options);
        Random random = cluster.random();
        History history = new History(() -> cluster.now() * 1_000);
        Nemesis nemesis = new Nemesis(cluster, c.faults(), c.faultGapMinMs(), c.faultGapMaxMs());
        List<String> violations = new ArrayList<>();
        Map<String, Op> finalReads = new TreeMap<>();

        try {
            cluster.start();
            if (!cluster.runUntil(() -> cluster.leaderCount() == 1, 1_000)) {
                violations.add("no leader elected within 1 s of startup");
            }

            List<SimClient> clients = new ArrayList<>();
            for (int p = 0; p < c.clients(); p++) {
                SimClient client = new SimClient(cluster, history, p, random, randomWorkload(random, p, c.keys()), 20);
                clients.add(client);
                client.start(random.nextInt(20));
            }
            nemesis.start();
            cluster.run(c.durationMs());

            nemesis.stop();
            clients.forEach(client -> client.stop(() -> {}));
            cluster.runUntil(() -> clients.stream().allMatch(SimClient::idle), 30_000);
            for (int id : cluster.ids()) {
                cluster.restart(id);
                cluster.resume(id);
            }
            cluster.network().heal();
            cluster.run(2_000);

            int reader = c.clients();
            int[] next = {0};
            SimClient finalReader = new SimClient(cluster, history, reader, random, () -> next[0] < c.keys()
                    ? new SimClient.Intent(Kind.GET, "k" + next[0]++, null)
                    : null, 0);
            boolean[] finished = {false};
            finalReader.whenDone(() -> finished[0] = true);
            finalReader.start(0);
            cluster.runUntil(() -> finished[0], 120_000);
            for (Op op : history.ops()) {
                if (op.process == reader) {
                    finalReads.put(op.key, op);
                }
            }
            cluster.checkLogMatching();

            violations.addAll(Checker.check(history, finalReads));
        } catch (SimulationFailure failure) {
            violations.add(failure.getMessage());
        }

        return new Result(c, violations, nemesis.timeline(), history.count(Status.OK), history.count(Status.INFO),
                cluster.invariants().committedCount(), cluster.invariants().termsWithLeader());
    }

    public static PlantedBugs plantedBug(String name) {
        return switch (name) {
            case "figure8" -> new PlantedBugs(true, false, false);
            case "vote" -> new PlantedBugs(false, true, false);
            case "fsync" -> new PlantedBugs(false, false, true);
            default -> throw new IllegalArgumentException("bug must be figure8, vote or fsync");
        };
    }

    private static java.util.function.Supplier<SimClient.Intent> randomWorkload(Random random, int process, int keys) {
        int[] counter = {0};
        return () -> {
            String key = "k" + random.nextInt(keys);
            double r = random.nextDouble();
            if (r < 0.45) {
                return new SimClient.Intent(Kind.PUT, key, "p" + process + "-" + (++counter[0]));
            }
            if (r < 0.9) {
                return new SimClient.Intent(Kind.GET, key, null);
            }
            return new SimClient.Intent(Kind.DELETE, key, null);
        };
    }

    /** Usage: {@code ChaosRunner <seed> |    /**
     * Usage: {@code ChaosRunner <seed> | <from>..<to> [--duration ms] [--nodes n] [--bug figure8|vote|fsync]}.
     */
    public static void main(String[] args) {
        String[] range = args[0].split("\\.\\.");
        long from = Long.parseLong(range[0]);
        long to = range.length > 1 ? Long.parseLong(range[1]) : from;
        long duration = Config.defaults(0).durationMs();
        int nodes = 3;
        PlantedBugs bugs = PlantedBugs.NONE;
        for (int i = 1; i + 1 < args.length; i += 2) {
            switch (args[i]) {
                case "--duration" -> duration = Long.parseLong(args[i + 1]);
                case "--nodes" -> nodes = Integer.parseInt(args[i + 1]);
                case "--bug" -> bugs = plantedBug(args[i + 1]);
                default -> throw new IllegalArgumentException("unknown option " + args[i]);
            }
        }
        int failed = 0;
        for (long seed = from; seed <= to; seed++) {
            long started = System.nanoTime();
            Result result = run(Config.defaults(seed).withDuration(duration).withNodes(nodes).withBugs(bugs));
            System.out.print(result.report().stripTrailing());
            System.out.printf(" [%d ms wall]%n", (System.nanoTime() - started) / 1_000_000);
            if (!result.passed()) {
                failed++;
            }
        }
        System.out.println(failed + " of " + (to - from + 1) + " seeds failed");
        System.exit(failed == 0 ? 0 : 1);
    }
}
