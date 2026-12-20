package dev.pratham.raftkv.raft.storage;

import dev.pratham.raftkv.raft.LogEntry;
import java.util.List;

/**
 * The replicated log, indexed from 1. Writes are buffered until {@link #sync()}; only synced
 * entries are guaranteed to survive a crash.
 */
public interface RaftLog extends AutoCloseable {

    long lastIndex();

    /** Term of the entry at {@code index}; 0 for index 0. */
    long term(long index);

    default long lastTerm() {
        return term(lastIndex());
    }

    LogEntry get(long index);

    /** Entries in {@code [from, toExclusive)}. */
    List<LogEntry> slice(long from, long toExclusive);

    /** Appends entries; the first must have index {@code lastIndex() + 1}. */
    void append(List<LogEntry> entries);

    /** Removes the entry at {@code index} and everything after it. */
    void truncateFrom(long index);

    /** Makes all appends and truncations so far durable. */
    void sync();

    @Override
    void close();
}
