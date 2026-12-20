package dev.pratham.raftkv.bench;

import static dev.pratham.raftkv.bench.BenchSupport.ms;

import dev.pratham.raftkv.client.KvClient;
import dev.pratham.raftkv.harness.process.ProcessCluster;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * GET latency with reads through the log vs. ReadIndex.
 *
 * <pre>./gradlew :bench:readLatency -PbenchArgs="--mode readindex --concurrency 1,16"</pre>
 */
public final class ReadLatencyBench {

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = BenchSupport.parse(args);
        Path out = Path.of(opts.getOrDefault("out", "bench/results"));
        String mode = opts.getOrDefault("mode", "log");
        int[] concurrency = Arrays.stream(opts.getOrDefault("concurrency", "1,16").split(",")).mapToInt(Integer::parseInt).toArray();
        Duration warmup = Duration.ofSeconds(Long.parseLong(opts.getOrDefault("warmup", "30")));
        Duration measure = Duration.ofSeconds(Long.parseLong(opts.getOrDefault("measure", "60")));
        int keys = 1_000;

        System.out.println("read latency: read.mode=" + mode + ", fsync=always, " + BenchSupport.machine());
        Path dir = Files.createTempDirectory("raftkv-bench");
        try (ProcessCluster cluster = new ProcessCluster(3, dir, List.of("--read.mode=" + mode))) {
            cluster.start();
            cluster.awaitUp(Duration.ofSeconds(30));
            cluster.awaitLeader(Duration.ofSeconds(10));
            try (KvClient kv = KvClient.connect(cluster.clientAddresses())) {
                byte[] value = new byte[128];
                for (int i = 0; i < keys; i++) {
                    kv.put("key-" + i, value);
                }
            }
            for (int c : concurrency) {
                ClosedLoop.Result r = ClosedLoop.run(cluster.clientAddresses(), c, warmup, measure,
                        (kv, thread, i) -> kv.get("key-" + ThreadLocalRandom.current().nextInt(keys)));
                String row = String.join(",", mode, String.valueOf(c), String.valueOf(r.ops()),
                        String.format("%.0f", r.throughput()), ms(r.latency(), 50), ms(r.latency(), 95),
                        ms(r.latency(), 99), ms(r.latency(), 100), String.valueOf(r.errors()));
                System.out.printf("concurrency %3d: %8.0f ops/s  p50 %s ms  p95 %s ms  p99 %s ms  max %s ms%n",
                        c, r.throughput(), ms(r.latency(), 50), ms(r.latency(), 95), ms(r.latency(), 99), ms(r.latency(), 100));
                BenchSupport.appendCsv(out.resolve("read-latency.csv"),
                        "read_mode,concurrency,ops,throughput_ops_s,p50_ms,p95_ms,p99_ms,max_ms,errors", row);
            }
        }
    }
}
