package dev.pratham.raftkv.raft;

import java.util.Random;

/** Randomized election deadline, re-drawn on every reset so split votes do not repeat. */
final class ElectionTimer {

    private final int minMs;
    private final int maxMs;
    private final Random random;
    private long deadline;

    ElectionTimer(int minMs, int maxMs, Random random) {
        this.minMs = minMs;
        this.maxMs = maxMs;
        this.random = random;
    }

    void reset(long now) {
        deadline = now + minMs + random.nextInt(maxMs - minMs + 1);
    }

    boolean expired(long now) {
        return now >= deadline;
    }
}
