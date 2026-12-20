package dev.pratham.raftkv.bench;

import dev.pratham.raftkv.client.KvClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.HdrHistogram.Recorder;

/**
 * Closed-loop load: N threads, each with its own connection, issue the next request as soon as
 * the previous one returns. Latency is recorded in microseconds.
 */
final class ClosedLoop {

    interface Operation {
        void run(KvClient kv, int thread, long iteration);
    }

    record Result(org.HdrHistogram.Histogram latency, long ops, double seconds, long errors) {
        double throughput() {
            return ops / seconds;
        }
    }

    static Result run(List<String> cluster, int concurrency, Duration warmup, Duration measure, Operation op)
            throws InterruptedException {
        Recorder recorder = new Recorder(3);
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicLong errors = new AtomicLong();
        List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < concurrency; t++) {
            int thread = t;
            threads.add(Thread.ofPlatform().name("load-" + t).start(() -> {
                try (KvClient kv = KvClient.connect(cluster)) {
                    long i = 0;
                    while (running.get()) {
                        long start = System.nanoTime();
                        try {
                            op.run(kv, thread, i++);
                            recorder.recordValue((System.nanoTime() - start) / 1_000);
                        } catch (RuntimeException e) {
                            errors.incrementAndGet();
                        }
                    }
                }
            }));
        }
        Thread.sleep(warmup.toMillis());
        recorder.getIntervalHistogram(); // discard warm-up
        long errorsBefore = errors.get();
        long start = System.nanoTime();
        Thread.sleep(measure.toMillis());
        org.HdrHistogram.Histogram h = recorder.getIntervalHistogram();
        double seconds = (System.nanoTime() - start) / 1e9;
        long measuredErrors = errors.get() - errorsBefore;
        running.set(false);
        for (Thread t : threads) {
            t.join();
        }
        return new Result(h, h.getTotalCount(), seconds, measuredErrors);
    }
}
