package dev.pratham.raftkv.raft;

/**
 * Monotonic millisecond time source. Injected so that the simulation can run every node on one
 * virtual clock.
 */
@FunctionalInterface
public interface Clock {

    long millis();

    static Clock system() {
        return () -> System.nanoTime() / 1_000_000L;
    }
}
