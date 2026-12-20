package dev.pratham.raftkv.harness.check;

import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;

/**
 * Every client operation of a test run, with invocation and completion times. Times are strictly
 * increasing across the history, so "A completed before B was invoked" is a plain comparison.
 */
public final class History {

    public enum Kind {
        PUT,
        GET,
        DELETE
    }

    public enum Status {
        PENDING,
        /** Definitely happened, with the recorded result. */
        OK,
        /** Definitely did not happen. */
        FAIL,
        /** Indeterminate: timed out, may or may not have taken effect. */
        INFO
    }

    public static final class Op {
        public final int id;
        public final int process;
        public final Kind kind;
        public final String key;
        /** For PUT the value written; for GET the value read (null: not found). */
        private String value;
        public final long invokedAt;
        private long completedAt = Long.MAX_VALUE;
        private Status status = Status.PENDING;

        Op(int id, int process, Kind kind, String key, String value, long invokedAt) {
            this.id = id;
            this.process = process;
            this.kind = kind;
            this.key = key;
            this.value = value;
            this.invokedAt = invokedAt;
        }

        public String value() {
            return value;
        }

        public long completedAt() {
            return completedAt;
        }

        public Status status() {
            return status;
        }

        public boolean isWrite() {
            return kind != Kind.GET;
        }

        @Override
        public String toString() {
            String what = switch (kind) {
                case PUT -> "PUT " + key + "=" + value;
                case DELETE -> "DELETE " + key;
                case GET -> "GET " + key + (status == Status.OK ? " -> " + (value == null ? "(none)" : value) : "");
            };
            String end = completedAt == Long.MAX_VALUE ? "?" : String.valueOf(completedAt);
            return "#" + id + " p" + process + " " + what + " [" + invokedAt + ", " + end + "] " + status;
        }
    }

    private final LongSupplier clock;
    private final List<Op> ops = new ArrayList<>();
    private long lastTimestamp = Long.MIN_VALUE;

    /** @param clock any monotonic time source; ties are broken by call order */
    public History(LongSupplier clock) {
        this.clock = clock;
    }

    public synchronized Op invoke(int process, Kind kind, String key, String value) {
        Op op = new Op(ops.size(), process, kind, key, value, timestamp());
        ops.add(op);
        return op;
    }

    public synchronized void ok(Op op) {
        complete(op, Status.OK);
    }

    public synchronized void okRead(Op op, String valueRead) {
        op.value = valueRead;
        complete(op, Status.OK);
    }

    public synchronized void fail(Op op) {
        complete(op, Status.FAIL);
    }

    /** The outcome is unknown; the op stays open forever as far as the checker is concerned. */
    public synchronized void info(Op op) {
        op.status = Status.INFO;
    }

    private void complete(Op op, Status status) {
        if (op.status != Status.PENDING) {
            throw new IllegalStateException("op completed twice: " + op);
        }
        op.completedAt = timestamp();
        op.status = status;
    }

    private long timestamp() {
        lastTimestamp = Math.max(clock.getAsLong(), lastTimestamp + 1);
        return lastTimestamp;
    }

    public synchronized List<Op> ops() {
        return List.copyOf(ops);
    }

    public synchronized long count(Status status) {
        return ops.stream().filter(o -> o.status == status).count();
    }
}
