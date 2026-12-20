package dev.pratham.raftkv.harness.sim;

import dev.pratham.raftkv.harness.check.History;
import dev.pratham.raftkv.harness.check.History.Kind;
import dev.pratham.raftkv.kv.Command;
import dev.pratham.raftkv.kv.Response;
import java.nio.charset.StandardCharsets;
import java.util.Random;
import java.util.function.Supplier;

/**
 * Event-driven twin of {@code KvClient}: same retry rules (follow leader hints, retry timeouts on
 * the next node with the same sequence number), recorded into a {@link History}.
 */
final class SimClient {

    static final long REQUEST_TIMEOUT_MS = 500;
    static final long OPERATION_TIMEOUT_MS = 5_000;

    /** What to do next; returns null when the client should stop. */
    record Intent(Kind kind, String key, String value) {}

    private final SimCluster cluster;
    private final History history;
    private final int process;
    private final long clientId;
    private final Random random;
    private final Supplier<Intent> workload;
    private final long thinkMaxMs;

    private long seq;
    private int target;
    private int attempt;
    private History.Op current;
    private Command command;
    private long deadline;
    private boolean stopped;
    private Runnable onIdle;

    SimClient(SimCluster cluster, History history, int process, Random random, Supplier<Intent> workload, long thinkMaxMs) {
        this.cluster = cluster;
        this.history = history;
        this.process = process;
        this.clientId = random.nextLong();
        this.random = random;
        this.workload = workload;
        this.thinkMaxMs = thinkMaxMs;
        this.target = 1 + random.nextInt(cluster.ids().size());
    }

    void start(long delayMs) {
        cluster.schedule(delayMs, this::nextOp);
    }

    /** Stops after the current operation; {@code then} runs once the client is idle. */
    void stop(Runnable then) {
        stopped = true;
        onIdle = then;
        if (current == null) {
            fireIdle();
        }
    }

    /** Runs {@code then} once the workload is exhausted. */
    void whenDone(Runnable then) {
        onIdle = then;
    }

    boolean idle() {
        return current == null;
    }

    private void nextOp() {
        if (stopped) {
            fireIdle();
            return;
        }
        Intent intent = workload.get();
        if (intent == null) {
            stopped = true;
            fireIdle();
            return;
        }
        current = history.invoke(process, intent.kind(), intent.key(), intent.value());
        long s = ++seq;
        command = switch (intent.kind()) {
            case PUT -> new Command.Put(clientId, s, intent.key(), intent.value().getBytes(StandardCharsets.UTF_8));
            case GET -> new Command.Get(clientId, s, intent.key());
            case DELETE -> new Command.Delete(clientId, s, intent.key());
        };
        deadline = cluster.now() + OPERATION_TIMEOUT_MS;
        send();
    }

    private void send() {
        int a = ++attempt;
        cluster.clientRequest(target, command, r -> onResponse(a, r));
        cluster.schedule(REQUEST_TIMEOUT_MS, () -> {
            if (a == attempt && current != null) {
                retry(true, 0);
            }
        });
    }

    private void onResponse(int a, Response r) {
        if (a != attempt || current == null) {
            return;
        }
        switch (r) {
            case Response.Ok ok -> finish(ok.value());
            case Response.NotFound nf -> finish(null);
            case Response.NotLeader nl -> {
                boolean hint = nl.leaderHint() >= 1 && nl.leaderHint() <= cluster.ids().size() && nl.leaderHint() != target;
                if (hint) {
                    target = nl.leaderHint();
                    retry(false, 0);
                } else {
                    retry(true, 10 + random.nextInt(20));
                }
            }
            case Response.Timeout t -> retry(true, 10 + random.nextInt(20));
            case Response.Error e -> {
                history.fail(current);
                done();
            }
            case Response.Range range -> throw new IllegalStateException("unexpected range response");
        }
    }

    private void retry(boolean nextNode, long backoffMs) {
        attempt++; // invalidate any reply still in flight for the previous attempt
        if (nextNode) {
            target = target % cluster.ids().size() + 1;
        }
        if (cluster.now() >= deadline) {
            history.info(current);
            done();
            return;
        }
        cluster.schedule(backoffMs, () -> {
            if (current != null) {
                send();
            }
        });
    }

    private void finish(byte[] value) {
        if (current.kind == Kind.GET) {
            history.okRead(current, value == null ? null : new String(value, StandardCharsets.UTF_8));
        } else {
            history.ok(current);
        }
        done();
    }

    private void done() {
        current = null;
        command = null;
        cluster.schedule(thinkMaxMs == 0 ? 0 : random.nextInt((int) thinkMaxMs + 1), this::nextOp);
    }

    private void fireIdle() {
        if (onIdle != null) {
            Runnable r = onIdle;
            onIdle = null;
            r.run();
        }
    }
}
