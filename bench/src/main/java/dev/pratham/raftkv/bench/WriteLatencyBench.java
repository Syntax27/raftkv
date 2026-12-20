package dev.pratham.raftkv.bench;

import static dev.pratham.raftkv.bench.BenchSupport.ms;

import dev.pratham.raftkv.harness.process.ProcessCluster;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * PUT latency and throughput against 3 local JVMs, closed loop, 128-byte values.
 *
 * <pre>./gradlew :bench:writeLatency -PbenchArgs="--fsync always --concurrency 1,4,16,64"</pre>
 */
public final class WriteLatencyBench {

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = BenchSupport.parse(args);
        Path out = Path.of(opts.getOrDefault("out", "bench/results"));
        String fsync = opts.getOrDefault("fsync", "always");
        int[] concurrency = Arrays.stream(opts.getOrDefault("concurrency", "1,4,16,64").split(",")).mapToInt(Integer::parseInt).toArray();
        Duration warmup = Duration.ofSeconds(Long.parseLong(opts.getOrDefault("warmup", "30")));
        Duration measure = Duration.ofSeconds(Long.parseLong(opts.getOrDefault("measure", "60")));
        int valueSize = Integer.parseInt(opts.getOrDefault("value-size", "128"));
        int keys = 10_000;

        System.out.println("write latency: fsync=" + fsync + ", " + valueSize + " B values, " + BenchSupport.machine());
        Path dir = Files.createTempDirectory("raftkv-bench");
        try (ProcessCluster cluster = new ProcessCluster(3, dir, List.of("--fsync=" + fsync))) {
            cluster.start();
            cluster.awaitUp(Duration.ofSeconds(30));
            cluster.awaitLeader(Duration.ofSeconds(10));
            byte[] value = new byte[valueSize];
            ThreadLocalRandom.current().nextBytes(value);

            for (int c : concurrency) {
                ClosedLoop.Result r = ClosedLoop.run(cluster.clientAddresses(), c, warmup, measure,
                        (kv, thread, i) -> kv.put("key-" + ThreadLocalRandom.current().nextInt(keys), value));
                String row = String.join(",", fsync, String.valueOf(c), String.valueOf(r.ops()),
                        String.format("%.0f", r.throughput()), ms(r.latency(), 50), ms(r.latency(), 95),
                        ms(r.latency(), 99), ms(r.latency(), 100), String.valueOf(r.errors()));
                System.out.printf("concurrency %3d: %8.0f ops/s  p50 %s ms  p95 %s ms  p99 %s ms  max %s ms  errors %d%n",
                        c, r.throughput(), ms(r.latency(), 50), ms(r.latency(), 95), ms(r.latency(), 99),
                        ms(r.latency(), 100), r.errors());
                BenchSupport.appendCsv(out.resolve("write-latency.csv"),
                        "fsync,concurrency,ops,throughput_ops_s,p50_ms,p95_ms,p99_ms,max_ms,errors", row);
            }
        }
    }
}
