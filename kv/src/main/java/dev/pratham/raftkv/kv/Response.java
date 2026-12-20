package dev.pratham.raftkv.kv;

import java.util.List;

public sealed interface Response {

    /** Success. {@code value} is the value read, or null for writes. */
    record Ok(byte[] value) implements Response {}

    record NotFound() implements Response {}

    record NotLeader(int leaderHint) implements Response {}

    /** Outcome unknown: the command may or may not have been applied. Retry with the same seq. */
    record Timeout() implements Response {}

    record Range(List<KeyValue> entries) implements Response {
        public Range {
            entries = List.copyOf(entries);
        }
    }

    record Error(String message) implements Response {}

    record KeyValue(String key, byte[] value) {}
}
