package dev.pratham.raftkv.raft;

/** Deterministic state machine driven by committed log entries, in index order, exactly once. */
public interface StateMachine {

    /** Applies a committed non-noop entry and returns an encoded result for the proposer. */
    byte[] apply(LogEntry entry);
}
