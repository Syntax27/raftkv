package dev.pratham.raftkv.raft;

import java.util.List;

/**
 * Static configuration of one node.
 *
 * @param peerIds the other members of the cluster (not including this node)
 */
public record RaftConfig(
        int nodeId,
        List<Integer> peerIds,
        int electionTimeoutMinMs,
        int electionTimeoutMaxMs,
        int heartbeatMs,
        int rpcTimeoutMs,
        int maxEntriesPerAppend,
        PlantedBugs bugs) {

    public RaftConfig {
        peerIds = List.copyOf(peerIds);
        if (peerIds.contains(nodeId)) {
            throw new IllegalArgumentException("peerIds must not contain the node itself");
        }
        if (electionTimeoutMinMs <= heartbeatMs || electionTimeoutMaxMs < electionTimeoutMinMs) {
            throw new IllegalArgumentException("need heartbeat < election timeout min <= max");
        }
        if (maxEntriesPerAppend < 1) {
            throw new IllegalArgumentException("maxEntriesPerAppend must be positive");
        }
    }

    public static RaftConfig of(int nodeId, List<Integer> peerIds) {
        return new RaftConfig(nodeId, peerIds, 150, 300, 50, 100, 64, PlantedBugs.NONE);
    }

    public RaftConfig withElectionTimeout(int minMs, int maxMs) {
        return new RaftConfig(nodeId, peerIds, minMs, maxMs, heartbeatMs, rpcTimeoutMs, maxEntriesPerAppend, bugs);
    }

    public RaftConfig withHeartbeat(int ms) {
        return new RaftConfig(nodeId, peerIds, electionTimeoutMinMs, electionTimeoutMaxMs, ms, rpcTimeoutMs, maxEntriesPerAppend, bugs);
    }

    public RaftConfig withBugs(PlantedBugs planted) {
        return new RaftConfig(nodeId, peerIds, electionTimeoutMinMs, electionTimeoutMaxMs, heartbeatMs, rpcTimeoutMs, maxEntriesPerAppend, planted);
    }

    public int clusterSize() {
        return peerIds.size() + 1;
    }

    public int majority() {
        return clusterSize() / 2 + 1;
    }
}
