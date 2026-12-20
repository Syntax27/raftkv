package dev.pratham.raftkv.raft.message;

public record RequestVote(long term, int candidateId, long lastLogIndex, long lastLogTerm) implements RaftMessage {}
