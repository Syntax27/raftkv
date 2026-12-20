package dev.pratham.raftkv.raft.storage;

/** The two fields Raft must persist before answering any RPC. {@code votedFor} is -1 for none. */
public record PersistentState(long currentTerm, int votedFor) {

    public static final PersistentState INITIAL = new PersistentState(0, -1);
}
