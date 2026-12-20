package dev.pratham.raftkv.kv;

/**
 * A client operation. The same type travels over the client protocol and is stored in the log.
 * {@code clientId} and {@code seq} make retries idempotent (see {@link KvStateMachine}).
 */
public sealed interface Command {

    long clientId();

    long seq();

    /** Reads can be served through ReadIndex instead of the log. */
    default boolean isRead() {
        return false;
    }

    record Put(long clientId, long seq, String key, byte[] value) implements Command {}

    record Delete(long clientId, long seq, String key) implements Command {}

    record Get(long clientId, long seq, String key) implements Command {
        @Override
        public boolean isRead() {
            return true;
        }
    }

    /** Keys in {@code [startKey, endKey)}; an empty endKey means no upper bound. */
    record Scan(long clientId, long seq, String startKey, String endKey, int limit) implements Command {
        @Override
        public boolean isRead() {
            return true;
        }
    }
}
