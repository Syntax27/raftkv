package dev.pratham.raftkv.raft;

/** What happened to a proposed command or a read. */
public sealed interface Outcome {

    /** The command was committed and applied. {@code result} is whatever the state machine returned. */
    record Committed(byte[] result) implements Outcome {}

    /**
     * This node is not the leader, or the entry was overwritten by another leader. The command was
     * not applied at this index; retry on the hinted leader.
     */
    record NotLeader(int leaderHint) implements Outcome {}

    /**
     * Leadership was lost while the command was in flight. It may or may not commit later; the
     * client has to retry with the same sequence number and let de-duplication sort it out.
     */
    record Unknown() implements Outcome {}
}
