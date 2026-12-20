package dev.pratham.raftkv.raft;

/** Point-in-time view of a node, safe to hand to other threads. */
public record NodeStatus(
        int nodeId, Role role, long term, int leaderId, long commitIndex, long lastApplied, long lastLogIndex) {

    public String toJson() {
        return "{\"nodeId\":" + nodeId
                + ",\"role\":\"" + role + "\""
                + ",\"term\":" + term
                + ",\"leaderId\":" + leaderId
                + ",\"commitIndex\":" + commitIndex
                + ",\"lastApplied\":" + lastApplied
                + ",\"logSize\":" + lastLogIndex
                + "}";
    }
}
