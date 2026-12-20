package dev.pratham.raftkv.bench;

import dev.pratham.raftkv.client.KvClient;
import dev.pratham.raftkv.harness.process.ProcessCluster;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import org.HdrHistogram.Histogram;

/**
 * Leader failover time. Each trial: a writer issues PUTs back to back; at T0 the leader is killed
 * with {@code kill -9}. Two times are recorded:
 *
 * <ul>
 *   <li><b>election</b>: T0 until one of the surviving nodes reports itself leader on
 *       {@code /status} (polled every 2 ms);
 *   <li><b>failover</b>: T0 until the first PUT acknowledged by a different node returns to the
 *       client, i.e. what an application sees.
 * </ul>
 *
 * <pre>./gradlew :bench:electionTime -PbenchArgs="--trials 100 --election 150-300"</pre>
 */
public final class ElectionTimeBench {

    private static final Pattern LEADER = Pattern.compile("\"role\":\"LEADER\"");

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = BenchSupport.parse(args);
        Path out = Path.of(opts.getOrDefault("out", "bench/results"));
        int trials = Integer.parseInt(opts.getOrDefault("trials", "100"));
        String[] range = opts.getOrDefault("election", "150-300").split("-");
        int min = Integer.parseInt(range[0]);
        int max = Integer.parseInt(range[1]);
        int heartbeat = Integer.parseInt(opts.getOrDefault("heartbeat", "50"));

        System.out.printf("failover: election timeout [%d, %d] ms, heartbeat %d ms, %d trials, %s%n",
                min, max, heartbeat, trials, BenchSupport.machine());
        Path dir = Files.createTempDirectory("raftkv-bench");
        Histogram election = new Histogram(3);
        Histogram failover = new Histogram(3);
        List<String> settings = List.of("--election.timeout.min.ms=" + min, "--election.timeout.max.ms=" + max,
                "--heartbeat.ms=" + heartbeat);
        try (ProcessCluster cluster = new ProcessCluster(3, dir, settings)) {
            cluster.start();
            cluster.awaitUp(Duration.ofSeconds(30));
            for (int trial = 1; trial <= trials; trial++) {
                int leader = cluster.awaitLeader(Duration.ofSeconds(10));
                long[] t = trial(cluster, leader);
                election.recordValue(t[0]);
                failover.recordValue(t[1]);
                System.out.printf("trial %3d: killed leader %d, election %d ms, failover %d ms%n",
                        trial, leader, t[0], t[1]);
                BenchSupport.appendCsv(out.resolve("failover-trials.csv"),
                        "election_min_ms,election_max_ms,trial,election_ms,failover_ms",
                        min + "," + max + "," + trial + "," + t[0] + "," + t[1]);
                cluster.restart(leader);
                cluster.awaitUp(Duration.ofSeconds(30));
                Thread.sleep(1_000); // let the restarted node catch up before the next kill
            }
        }
        for (var entry : List.of(Map.entry("election", election), Map.entry("failover", failover))) {
            Histogram h = entry.getValue();
            System.out.printf("%s ms: median %d  p90 %d  p99 %d  max %d  min %d%n", entry.getKey(),
                    h.getValueAtPercentile(50), h.getValueAtPercentile(90), h.getValueAtPercentile(99),
                    h.getMaxValue(), h.getMinValue());
            BenchSupport.appendCsv(out.resolve("failover.csv"),
                    "election_min_ms,election_max_ms,metric,trials,median_ms,p90_ms,p99_ms,max_ms,min_ms",
                    String.join(",", String.valueOf(min), String.valueOf(max), entry.getKey(), String.valueOf(trials),
                            String.valueOf(h.getValueAtPercentile(50)), String.valueOf(h.getValueAtPercentile(90)),
                            String.valueOf(h.getValueAtPercentile(99)), String.valueOf(h.getMaxValue()),
                            String.valueOf(h.getMinValue())));
        }
    }

    /** Returns {election ms, failover ms}. */
    private static long[] trial(ProcessCluster cluster, int leader) throws InterruptedException {
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicLong killedAt = new AtomicLong();
        AtomicLong recoveredAt = new AtomicLong();
        Thread writer = Thread.ofPlatform().start(() -> {
            try (KvClient kv = KvClient.connect(cluster.clientAddresses(), Duration.ofMillis(500), Duration.ofSeconds(30))) {
                long i = 0;
                while (running.get()) {
                    kv.put("failover", Long.toString(i++).getBytes());
                    long now = System.nanoTime();
                    long t0 = killedAt.get();
                    if (t0 != 0 && now > t0 && kv.currentTarget() != leader) {
                        recoveredAt.compareAndSet(0, now);
                        return;
                    }
                }
            }
        });
        Thread.sleep(500); // steady state
        killedAt.set(System.nanoTime());
        cluster.kill(leader);
        long electedAt = 0;
        long deadline = System.nanoTime() + 30_000_000_000L;
        while (electedAt == 0 && System.nanoTime() < deadline) {
            for (int id : cluster.ids()) {
                if (id == leader) {
                    continue;
                }
                Optional<String> s = cluster.status(id);
                if (s.isPresent() && LEADER.matcher(s.get()).find()) {
                    electedAt = System.nanoTime();
                    break;
                }
            }
            Thread.sleep(2);
        }
        writer.join(30_000);
        running.set(false);
        if (electedAt == 0 || recoveredAt.get() == 0) {
            throw new IllegalStateException("no new leader / no write succeeded within 30 s of killing the leader");
        }
        return new long[] {
            (electedAt - killedAt.get()) / 1_000_000, (recoveredAt.get() - killedAt.get()) / 1_000_000
        };
    }
}
