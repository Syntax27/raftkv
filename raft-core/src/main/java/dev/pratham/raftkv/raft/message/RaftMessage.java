package dev.pratham.raftkv.raft.message;

/** The RPCs from Figure 2 of the Raft paper. Every message carries the sender's term. */
public sealed interface RaftMessage
        permits RequestVote, RequestVoteReply, AppendEntries, AppendEntriesReply {

    long term();
}
