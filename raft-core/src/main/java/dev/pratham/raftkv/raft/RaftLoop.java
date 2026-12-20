package dev.pratham.raftkv.raft;

import dev.pratham.raftkv.raft.message.Envelope;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The thread that owns a {@link RaftNode}. Network readers and client handlers never touch Raft
 * state; they enqueue events here. Each iteration drains whatever is queued, runs the timers, and
 * calls {@link RaftNode#flush()} once, so one fsync covers the whole batch.
 */
public final class RaftLoop implements Executor, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RaftLoop.class);
    private static final int MAX_BATCH = 4096;

    private sealed interface Event {}

    private record Inbound(Envelope envelope) implements Event {}

    private record Task(Runnable action) implements Event {}

    private record Shutdown() implements Event {}

    private final RaftNode node;
    private final long tickMs;
    private final Consumer<Throwable> onFatal;
    private final BlockingQueue<Event> queue = new LinkedBlockingQueue<>();
    private final Thread thread;
    private volatile NodeStatus status;

    public RaftLoop(RaftNode node, long tickMs, Consumer<Throwable> onFatal) {
        this.node = node;
        this.tickMs = tickMs;
        this.onFatal = onFatal;
        this.status = node.status();
        this.thread = Thread.ofPlatform().name("raft-loop-" + node.id()).unstarted(this::run);
    }

    public void start() {
        thread.start();
    }

    /** Called by transport reader threads. */
    public void deliver(Envelope envelope) {
        queue.add(new Inbound(envelope));
    }

    /** Runs {@code task} on the loop thread, where it may call into the node. */
    @Override
    public void execute(Runnable task) {
        queue.add(new Task(task));
    }

    /** Latest status, refreshed every iteration. Safe from any thread. */
    public NodeStatus status() {
        return status;
    }

    @Override
    public void close() {
        queue.add(new Shutdown());
        try {
            thread.join(2_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void run() {
        List<Event> batch = new ArrayList<>();
        try {
            while (true) {
                Event first = queue.poll(tickMs, TimeUnit.MILLISECONDS);
                if (first != null) {
                    batch.add(first);
                    queue.drainTo(batch, MAX_BATCH);
                }
                for (Event event : batch) {
                    switch (event) {
                        case Inbound in -> node.handle(in.envelope());
                        case Task task -> task.action().run();
                        case Shutdown s -> {
                            node.flush();
                            return;
                        }
                    }
                }
                batch.clear();
                node.tick();
                node.flush();
                status = node.status();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            log.error("node={} event loop died", node.id(), t);
            onFatal.accept(t);
        }
    }
}
