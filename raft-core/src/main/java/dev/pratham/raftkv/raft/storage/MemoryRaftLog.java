package dev.pratham.raftkv.raft.storage;

import dev.pratham.raftkv.raft.LogEntry;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * In-memory log that models fsync: it keeps a separate copy of what has been synced, and
 * {@link #crash} rolls back to it. Used by unit tests and the simulator.
 */
public final class MemoryRaftLog implements RaftLog {

    private final List<LogEntry> entries = new ArrayList<>();
    private final List<LogEntry> durable = new ArrayList<>();
    /** Lowest index touched since the last sync; everything below it is already durable. */
    private long dirtyFrom = Long.MAX_VALUE;

    @Override
    public long lastIndex() {
        return entries.size();
    }

    @Override
    public long term(long index) {
        if (index == 0) {
            return 0;
        }
        return get(index).term();
    }

    @Override
    public LogEntry get(long index) {
        if (index < 1 || index > entries.size()) {
            throw new IndexOutOfBoundsException("index " + index + ", lastIndex " + entries.size());
        }
        return entries.get((int) (index - 1));
    }

    @Override
    public List<LogEntry> slice(long from, long toExclusive) {
        if (from > toExclusive || from < 1 || toExclusive > entries.size() + 1) {
            throw new IndexOutOfBoundsException("[" + from + ", " + toExclusive + ") of " + entries.size());
        }
        return List.copyOf(entries.subList((int) from - 1, (int) toExclusive - 1));
    }

    @Override
    public void append(List<LogEntry> batch) {
        for (LogEntry e : batch) {
            if (e.index() != entries.size() + 1) {
                throw new IllegalArgumentException("expected index " + (entries.size() + 1) + ", got " + e.index());
            }
            dirtyFrom = Math.min(dirtyFrom, e.index());
            entries.add(e);
        }
    }

    @Override
    public void truncateFrom(long index) {
        if (index < 1) {
            throw new IllegalArgumentException("index " + index);
        }
        if (index > entries.size()) {
            return;
        }
        entries.subList((int) index - 1, entries.size()).clear();
        dirtyFrom = Math.min(dirtyFrom, index);
    }

    @Override
    public void sync() {
        if (dirtyFrom == Long.MAX_VALUE) {
            return;
        }
        int from = (int) dirtyFrom - 1;
        durable.subList(Math.min(from, durable.size()), durable.size()).clear();
        if (from < entries.size()) {
            durable.addAll(entries.subList(from, entries.size()));
        }
        dirtyFrom = Long.MAX_VALUE;
    }

    /**
     * Simulates a power failure. Unsynced changes are lost, except that the OS may already have
     * written back some of them, so either nothing after the synced prefix survives or a random
     * prefix of the unsynced entries does.
     */
    public void crash(Random random) {
        if (dirtyFrom != Long.MAX_VALUE) {
            List<LogEntry> survivors;
            if (random.nextBoolean()) {
                survivors = new ArrayList<>(durable);
            } else {
                int synced = (int) dirtyFrom - 1;
                int unsynced = Math.max(0, entries.size() - synced);
                int kept = synced + random.nextInt(unsynced + 1);
                survivors = new ArrayList<>(entries.subList(0, Math.min(kept, entries.size())));
            }
            entries.clear();
            entries.addAll(survivors);
            durable.clear();
            durable.addAll(survivors);
            dirtyFrom = Long.MAX_VALUE;
        }
    }

    @Override
    public void close() {}
}
