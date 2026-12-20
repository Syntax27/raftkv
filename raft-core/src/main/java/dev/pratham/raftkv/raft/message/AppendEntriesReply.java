package dev.pratham.raftkv.raft.message;

/**
 * Reply to {@link AppendEntries}.
 *
 * @param matchIndex on success, the last index known to match the leader's log
 * @param conflictTerm on failure, the term of the follower's entry at prevLogIndex, or 0 if the
 *     follower's log is too short
 * @param conflictIndex on failure, the first index the follower holds for conflictTerm, or its
 *     log length + 1 if the log is too short
 */
public record AppendEntriesReply(long term, boolean success, long matchIndex, long conflictTerm, long conflictIndex)
        implements RaftMessage {

    public static AppendEntriesReply success(long term, long matchIndex) {
        return new AppendEntriesReply(term, true, matchIndex, 0, 0);
    }

    public static AppendEntriesReply conflict(long term, long conflictTerm, long conflictIndex) {
        return new AppendEntriesReply(term, false, 0, conflictTerm, conflictIndex);
    }
}
