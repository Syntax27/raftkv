package dev.pratham.raftkv.raft.message;

import dev.pratham.raftkv.raft.LogEntry;
import java.util.List;

public record AppendEntries(
        long term, int leaderId, long prevLogIndex, long prevLogTerm, List<LogEntry> entries, long leaderCommit)
        implements RaftMessage {

    public AppendEntries {
        entries = List.copyOf(entries);
    }
}
