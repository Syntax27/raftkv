package dev.pratham.raftkv.harness.sim;

import dev.pratham.raftkv.raft.LogEntry;
import dev.pratham.raftkv.raft.RaftNode;
import dev.pratham.raftkv.raft.Role;
import dev.pratham.raftkv.raft.storage.RaftLog;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The safety properties from Figure 3 of the Raft paper, checked after every simulated step:
 *
 * <ol>
 *   <li>Election safety: at most one leader per term.
 *   <li>Log matching: if two logs hold an entry with the same index and term, the logs are
 *       identical up to that index (checked once a second of virtual time).
 *   <li>Leader completeness: a new leader's log holds every entry committed so far.
 *   <li>State machine safety: no two nodes apply different entries at the same index.
 * </ol>
 */
public final class InvariantChecker {

    private final Map<Long, Integer> leaderOfTerm = new HashMap<>();
    /** First entry seen committed at each index (index i at position i - 1). */
    private final List<LogEntry> committed = new ArrayList<>();
    private final List<LogEntry> applied = new ArrayList<>();
    private final Map<Integer, Long> checkedCommit = new HashMap<>();
    private final Map<Integer, Long> lastLeaderTerm = new HashMap<>();
    private final List<String> violations = new ArrayList<>();

    void onRestart(int nodeId) {
        checkedCommit.put(nodeId, 0L);
    }

    void afterStep(int nodeId, RaftNode node, long appliedBefore) {
        RaftLog log = node.log();
        long term = node.currentTerm();

        if (node.role() == Role.LEADER) {
            Integer other = leaderOfTerm.putIfAbsent(term, nodeId);
            if (other != null && other != nodeId) {
                violation("election safety: nodes " + other + " and " + nodeId + " were both leader in term " + term);
            }
            if (lastLeaderTerm.getOrDefault(nodeId, -1L) != term) {
                lastLeaderTerm.put(nodeId, term);
                for (int i = 1; i <= committed.size(); i++) {
                    LogEntry c = committed.get(i - 1);
                    if (log.lastIndex() < i || !log.get(i).equals(c)) {
                        violation("leader completeness: node " + nodeId + " became leader in term " + term
                                + " without committed " + c);
                        break;
                    }
                }
            }
        }

        long from = checkedCommit.getOrDefault(nodeId, 0L) + 1;
        for (long i = from; i <= node.commitIndex(); i++) {
            LogEntry e = log.get(i);
            if (i <= committed.size()) {
                LogEntry c = committed.get((int) i - 1);
                if (!c.equals(e)) {
                    violation("committed entry changed: index " + i + " was committed as " + c
                            + " but node " + nodeId + " committed " + e);
                }
            } else {
                committed.add(e);
            }
        }
        checkedCommit.put(nodeId, Math.max(from - 1, node.commitIndex()));

        for (long i = appliedBefore + 1; i <= node.lastApplied(); i++) {
            LogEntry e = log.get(i);
            if (i <= applied.size()) {
                if (!applied.get((int) i - 1).equals(e)) {
                    violation("state machine safety: node " + nodeId + " applied " + e + " at index " + i
                            + " but another node applied " + applied.get((int) i - 1));
                }
            } else if (i == applied.size() + 1) {
                applied.add(e);
            }
        }
    }

    void checkLogMatching(List<SimCluster.SimNode> nodes) {
        for (int a = 0; a < nodes.size(); a++) {
            for (int b = a + 1; b < nodes.size(); b++) {
                RaftLog x = nodes.get(a).log;
                RaftLog y = nodes.get(b).log;
                long top = Math.min(x.lastIndex(), y.lastIndex());
                long match = top;
                while (match > 0 && x.term(match) != y.term(match)) {
                    match--;
                }
                for (long i = match; i >= 1; i--) {
                    if (!x.get(i).equals(y.get(i))) {
                        violation("log matching: nodes " + nodes.get(a).id + " and " + nodes.get(b).id
                                + " agree on index " + match + " (term " + x.term(match) + ") but differ at index " + i);
                        return;
                    }
                }
            }
        }
    }

    private void violation(String message) {
        if (violations.size() < 20) {
            violations.add(message);
        }
    }

    public List<String> violations() {
        return violations;
    }

    public long committedCount() {
        return committed.size();
    }

    public int termsWithLeader() {
        return leaderOfTerm.size();
    }
}
