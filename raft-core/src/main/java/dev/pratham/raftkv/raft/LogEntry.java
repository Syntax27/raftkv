package dev.pratham.raftkv.raft;

import java.util.Arrays;
import java.util.Objects;

/**
 * One slot of the replicated log. The command is opaque to Raft except for one convention: a
 * command whose first byte is {@code 0} is a no-op, which a new leader appends to commit entries
 * left over from earlier terms. Everything else belongs to the state machine.
 */
public record LogEntry(long term, long index, byte[] command) {

    public static final byte NOOP_TYPE = 0;
    private static final byte[] NOOP = {NOOP_TYPE};

    public LogEntry {
        Objects.requireNonNull(command, "command");
        if (term < 1 || index < 1) {
            throw new IllegalArgumentException("term and index start at 1: term=" + term + " index=" + index);
        }
        if (command.length == 0) {
            throw new IllegalArgumentException("empty command");
        }
    }

    public static LogEntry noop(long term, long index) {
        return new LogEntry(term, index, NOOP);
    }

    public boolean isNoop() {
        return command[0] == NOOP_TYPE;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof LogEntry e
                && term == e.term
                && index == e.index
                && Arrays.equals(command, e.command);
    }

    @Override
    public int hashCode() {
        return Objects.hash(term, index, Arrays.hashCode(command));
    }

    @Override
    public String toString() {
        return "LogEntry[term=" + term + ", index=" + index + ", bytes=" + command.length + "]";
    }
}
