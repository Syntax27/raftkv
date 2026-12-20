package dev.pratham.raftkv.harness.check;

import dev.pratham.raftkv.harness.check.History.Kind;
import dev.pratham.raftkv.harness.check.History.Op;
import dev.pratham.raftkv.harness.check.History.Status;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Runs the history checks on a finished run. The history must end with one final GET of every
 * key, issued after all faults were healed.
 */
public final class Checker {

    private static final long LINEARIZABILITY_BUDGET_MS = 10_000;

    private Checker() {}

    /** Returns human-readable violations; empty means the history passed. */
    public static List<String> check(History history, Map<String, Op> finalReads) {
        List<String> violations = new ArrayList<>();
        Map<String, List<Op>> byKey = history.ops().stream()
                .collect(Collectors.groupingBy(o -> o.key, TreeMap::new, Collectors.toList()));
        for (Map.Entry<String, List<Op>> e : byKey.entrySet()) {
            Op finalRead = finalReads.get(e.getKey());
            if (finalRead == null || finalRead.status() != Status.OK) {
                violations.add("no successful final read of key " + e.getKey());
                continue;
            }
            String lost = lostWrite(e.getValue(), finalRead);
            if (lost != null) {
                violations.add(lost);
                continue; // already broken; skip the expensive search
            }
            LinearizabilityChecker.Result r = LinearizabilityChecker.check(e.getValue(), LINEARIZABILITY_BUDGET_MS);
            if (!r.linearizable()) {
                violations.add("key " + e.getKey() + ": " + r.explanation());
            }
        }
        return violations;
    }

    /**
     * Durability check, phrased so a failure is easy to read: the value seen by the final read must
     * come from some write that was acknowledged or indeterminate, and no write acknowledged
     * strictly after it (and before the final read) may have been lost.
     */
    static String lostWrite(List<Op> ops, Op finalRead) {
        String key = finalRead.key;
        String finalValue = finalRead.value();
        List<Op> writes = ops.stream()
                .filter(Op::isWrite)
                .filter(o -> o.status() == Status.OK || o.status() == Status.INFO)
                .toList();

        List<Op> sources = writes.stream()
                .filter(w -> w.kind == Kind.DELETE ? finalValue == null : Objects.equals(w.value(), finalValue))
                .toList();
        if (finalValue != null && sources.isEmpty()) {
            return "key " + key + ": final value " + finalValue + " was never written by an acknowledged or pending write";
        }
        // The latest time at which the final value could have been written.
        long latestSourceEnd = sources.stream().mapToLong(Op::completedAt).max().orElse(Long.MIN_VALUE);
        if (finalValue == null && sources.isEmpty()) {
            latestSourceEnd = Long.MIN_VALUE; // still the initial "absent" state
        }
        for (Op w : writes) {
            if (w.status() == Status.OK && w.invokedAt > latestSourceEnd && w.completedAt() < finalRead.invokedAt) {
                return "key " + key + ": lost acknowledged write " + w + "; final read saw "
                        + (finalValue == null ? "(none)" : finalValue) + ", which was written before it";
            }
        }
        return null;
    }
}
