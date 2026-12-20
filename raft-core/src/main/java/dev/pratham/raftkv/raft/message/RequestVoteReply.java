package dev.pratham.raftkv.raft.message;

public record RequestVoteReply(long term, boolean voteGranted) implements RaftMessage {}
