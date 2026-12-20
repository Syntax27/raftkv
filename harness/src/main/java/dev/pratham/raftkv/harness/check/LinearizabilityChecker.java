package dev.pratham.raftkv.harness.check;

import dev.pratham.raftkv.harness.check.History.Kind;
import dev.pratham.raftkv.harness.check.History.Op;
import dev.pratham.raftkv.harness.check.History.Status;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.stream.Collectors;

/**
 * Checks that the operations on one key are linearizable with respect to a register (PUT writes a
 * value, DELETE writes "absent", GET reads). This is the Wing and Gong search with Lowe's
 * memoization, the same approach as Knossos and Porcupine: walk the history in time order, try to
 * linearize each pending call as early as possible, and backtrack when a return is reached whose
 * call could not be placed. The cache of (linearized set, state) pairs keeps the search from
 * revisiting the same configuration.
 *
 * <p>Indeterminate writes never return, so they may be linearized anywhere after their call, or
 * not at all. A PUT whose value no read ever observed can always be dropped without changing the
 * answer, which keeps the search small.
 */
public final class LinearizabilityChecker {

    public record Result(boolean linearizable, String explanation) {}

    private static final class Entry {
        final Op op;
        final int slot;
        final boolean call;
        final long time;
        Entry match;
        Entry prev;
        Entry next;

        Entry(Op op, int slot, boolean call, long time) {
            this.op = op;
            this.slot = slot;
            this.call = call;
            this.time = time;
        }
    }

    /**
     * The set of linearized ops is kept as a 128-bit Zobrist hash (XOR of a random value per op)
     * rather than a bitset: a bitset per cache entry makes memory grow with the square of the
     * history, which runs out of heap on long real-process runs. A false match needs a 128-bit
     * collision.
     */
    private record CacheKey(long hashA, long hashB, String state) {}

    private record Frame(Entry entry, String state) {}

    private LinearizabilityChecker() {}

    /** @param ops every operation on a single key; non-OK reads and failed ops are ignored */
    public static Result check(List<Op> ops, long budgetMillis) {
        Set<String> observed = ops.stream()
                .filter(o -> o.kind == Kind.GET && o.status() == Status.OK && o.value() != null)
                .map(Op::value)
                .collect(Collectors.toSet());
        List<Op> relevant = new ArrayList<>();
        for (Op o : ops) {
            boolean keep = switch (o.status()) {
                case OK -> true;
                case INFO -> o.kind == Kind.DELETE || (o.kind == Kind.PUT && observed.contains(o.value()));
                case FAIL, PENDING -> false;
            };
            if (keep) {
                relevant.add(o);
            }
        }

        List<Entry> entries = new ArrayList<>();
        for (int slot = 0; slot < relevant.size(); slot++) {
            Op op = relevant.get(slot);
            Entry call = new Entry(op, slot, true, op.invokedAt);
            Entry ret = new Entry(op, slot, false, op.status() == Status.OK ? op.completedAt() : Long.MAX_VALUE);
            call.match = ret;
            entries.add(call);
            entries.add(ret);
        }
        entries.sort(Comparator.comparingLong((Entry e) -> e.time).thenComparing(e -> !e.call));

        Entry head = new Entry(null, -1, true, Long.MIN_VALUE);
        Entry tail = head;
        for (Entry e : entries) {
            tail.next = e;
            e.prev = tail;
            tail = e;
        }

        long deadline = System.currentTimeMillis() + budgetMillis;
        Set<CacheKey> cache = new HashSet<>();
        Deque<Frame> stack = new ArrayDeque<>();
        SplittableRandom zobrist = new SplittableRandom(0x5EEDL);
        long[] zobristA = new long[relevant.size()];
        long[] zobristB = new long[relevant.size()];
        for (int i = 0; i < relevant.size(); i++) {
            zobristA[i] = zobrist.nextLong();
            zobristB[i] = zobrist.nextLong();
        }
        long hashA = 0;
        long hashB = 0;
        String state = null;
        Entry deepestStuck = null;
        int deepest = -1;
        long steps = 0;

        Entry e = head.next;
        while (head.next != null) {
            if ((++steps & 0xFFFF) == 0 && System.currentTimeMillis() > deadline) {
                return new Result(false, "search exceeded " + budgetMillis + " ms on " + relevant.size() + " ops; result unknown");
            }
            if (e.call) {
                if (applies(state, e.op)) {
                    long nextA = hashA ^ zobristA[e.slot];
                    long nextB = hashB ^ zobristB[e.slot];
                    String newState = step(state, e.op);
                    if (cache.add(new CacheKey(nextA, nextB, newState))) {
                        stack.push(new Frame(e, state));
                        state = newState;
                        hashA = nextA;
                        hashB = nextB;
                        lift(e);
                        e = head.next;
                        continue;
                    }
                }
                e = e.next;
            } else {
                if (stack.size() > deepest) {
                    deepest = stack.size();
                    deepestStuck = e;
                }
                if (stack.isEmpty()) {
                    return new Result(false, explain(deepestStuck, relevant));
                }
                Frame f = stack.pop();
                state = f.state();
                hashA ^= zobristA[f.entry().slot];
                hashB ^= zobristB[f.entry().slot];
                unlift(f.entry());
                e = f.entry().next;
            }
        }
        return new Result(true, "linearizable (" + relevant.size() + " ops)");
    }

    /** New register value after a write; for a read, returns the unchanged state. */
    private static String step(String state, Op op) {
        return switch (op.kind) {
            case PUT -> op.value();
            case DELETE -> null;
            case GET -> state;
        };
    }

    private static boolean applies(String state, Op op) {
        return op.kind != Kind.GET || Objects.equals(state, op.value());
    }

    private static void lift(Entry call) {
        call.prev.next = call.next;
        call.next.prev = call.prev;
        Entry ret = call.match;
        ret.prev.next = ret.next;
        if (ret.next != null) {
            ret.next.prev = ret.prev;
        }
    }

    private static void unlift(Entry call) {
        Entry ret = call.match;
        ret.prev.next = ret;
        if (ret.next != null) {
            ret.next.prev = ret;
        }
        call.prev.next = call;
        call.next.prev = call;
    }

    private static String explain(Entry stuck, List<Op> ops) {
        if (stuck == null) {
            return "not linearizable";
        }
        Op op = stuck.op;
        StringBuilder sb = new StringBuilder("not linearizable: no valid order places ").append(op).append('\n');
        sb.append("  operations overlapping it:\n");
        ops.stream()
                .filter(o -> o != op)
                .filter(o -> o.invokedAt <= op.completedAt() && (o.status() != Status.OK || o.completedAt() >= op.invokedAt))
                .limit(20)
                .forEach(o -> sb.append("    ").append(o).append('\n'));
        sb.append("  last writes completed before it:\n");
        ops.stream()
                .filter(o -> o.isWrite() && o.status() == Status.OK && o.completedAt() < op.invokedAt)
                .sorted(Comparator.comparingLong(Op::completedAt).reversed())
                .limit(3)
                .forEach(o -> sb.append("    ").append(o).append('\n'));
        return sb.toString();
    }
}
