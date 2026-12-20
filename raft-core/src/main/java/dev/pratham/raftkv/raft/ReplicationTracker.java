package dev.pratham.raftkv.raft;

import dev.pratham.raftkv.raft.storage.RaftLog;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Leader-side bookkeeping per follower: nextIndex, matchIndex, liveness and read rounds. */
final class ReplicationTracker {

    static final class Progress {
        long nextIndex;
        long matchIndex;
        long lastContact;
        long ackedRound;
        /** An AppendEntries carrying entries is outstanding; at most one per follower. */
        boolean inflight;
        /** Last index carried by the outstanding request; a reply at or past it completes it. */
        long inflightUpTo;
        long sentAt;
    }

    private final Map<Integer, Progress> peers = new TreeMap<>();

    ReplicationTracker(List<Integer> peerIds, long lastLogIndex, long now) {
        for (int id : peerIds) {
            Progress p = new Progress();
            p.nextIndex = lastLogIndex + 1;
            p.lastContact = now;
            peers.put(id, p);
        }
    }

    Progress get(int peerId) {
        return peers.get(peerId);
    }

    Collection<Integer> peerIds() {
        return peers.keySet();
    }

    void onSuccess(int peerId, long matchIndex) {
        Progress p = peers.get(peerId);
        // Replies can arrive reordered or duplicated, so only ever move forward.
        p.matchIndex = Math.max(p.matchIndex, matchIndex);
        p.nextIndex = Math.max(p.nextIndex, p.matchIndex + 1);
    }

    /**
     * Fast backtracking (Raft paper, end of section 5.3): skip the follower's whole conflicting
     * term instead of decrementing nextIndex one entry per round trip.
     */
    void onConflict(int peerId, long conflictTerm, long conflictIndex, RaftLog log) {
        Progress p = peers.get(peerId);
        long next = conflictIndex;
        if (conflictTerm > 0) {
            long lastOfTerm = lastIndexOfTerm(log, conflictTerm, Math.min(p.nextIndex - 1, log.lastIndex()));
            if (lastOfTerm > 0) {
                next = lastOfTerm + 1;
            }
        }
        next = Math.min(next, log.lastIndex() + 1);
        p.nextIndex = Math.max(Math.max(next, p.matchIndex + 1), 1);
    }

    private static long lastIndexOfTerm(RaftLog log, long term, long from) {
        for (long i = from; i > 0; i--) {
            long t = log.term(i);
            if (t == term) {
                return i;
            }
            if (t < term) {
                return 0;
            }
        }
        return 0;
    }

    /** Highest index stored on a majority, counting the leader's own durable index. */
    long quorumMatchIndex(long selfMatch, int majority) {
        long[] values = new long[peers.size() + 1];
        values[0] = selfMatch;
        int i = 1;
        for (Progress p : peers.values()) {
            values[i++] = p.matchIndex;
        }
        return kthLargest(values, majority);
    }

    /** Highest heartbeat round acknowledged by a majority (the leader counts as acknowledging all). */
    long quorumRound(int majority) {
        long[] values = new long[peers.size() + 1];
        values[0] = Long.MAX_VALUE;
        int i = 1;
        for (Progress p : peers.values()) {
            values[i++] = p.ackedRound;
        }
        return kthLargest(values, majority);
    }

    boolean hasQuorumContact(long now, long windowMs, int majority) {
        int live = 1;
        for (Progress p : peers.values()) {
            if (now - p.lastContact <= windowMs) {
                live++;
            }
        }
        return live >= majority;
    }

    private static long kthLargest(long[] values, int k) {
        Arrays.sort(values);
        return values[values.length - k];
    }
}
