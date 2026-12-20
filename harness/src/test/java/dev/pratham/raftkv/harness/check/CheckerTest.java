package dev.pratham.raftkv.harness.check;

import static org.assertj.core.api.Assertions.assertThat;

import dev.pratham.raftkv.harness.check.History.Kind;
import dev.pratham.raftkv.harness.check.History.Op;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The checkers must reject known-bad histories, or a green chaos run means nothing. */
class CheckerTest {

    private long clock;
    private final History h = new History(() -> clock);

    private Op put(int p, String k, String v) {
        return h.invoke(p, Kind.PUT, k, v);
    }

    private Op get(int p, String k) {
        return h.invoke(p, Kind.GET, k, null);
    }

    private boolean linearizable() {
        return LinearizabilityChecker.check(h.ops(), 5_000).linearizable();
    }

    @Test
    void sequentialHistoryIsLinearizable() {
        h.ok(put(0, "k", "a"));
        h.okRead(get(1, "k"), "a");
        h.ok(put(0, "k", "b"));
        h.okRead(get(1, "k"), "b");
        assertThat(linearizable()).isTrue();
    }

    @Test
    void readGoingBackInTimeIsRejected() {
        h.ok(put(0, "k", "a"));
        h.ok(put(0, "k", "b"));
        h.okRead(get(1, "k"), "a");
        LinearizabilityChecker.Result r = LinearizabilityChecker.check(h.ops(), 5_000);
        assertThat(r.linearizable()).isFalse();
        assertThat(r.explanation()).contains("GET k -> a");
    }

    @Test
    void concurrentWriteMayBeSeenEitherWay() {
        Op w = put(0, "k", "a");
        h.okRead(get(1, "k"), null);
        h.okRead(get(2, "k"), "a");
        h.ok(w);
        assertThat(linearizable()).isTrue();
    }

    @Test
    void readsMustAgreeOnOrderOfConcurrentWrites() {
        Op a = put(0, "k", "a");
        Op b = put(1, "k", "b");
        h.ok(a);
        h.ok(b);
        h.okRead(get(2, "k"), "a");
        h.okRead(get(3, "k"), "b"); // a then b is possible ...
        h.okRead(get(2, "k"), "a"); // ... but not back to a afterwards
        assertThat(linearizable()).isFalse();
    }

    @Test
    void indeterminateWriteMayTakeEffectLate() {
        Op w = put(0, "k", "a");
        h.info(w);
        h.okRead(get(1, "k"), null);
        clock += 1_000;
        h.okRead(get(1, "k"), "a");
        assertThat(linearizable()).isTrue();
    }

    @Test
    void valueNobodyWroteIsRejected() {
        h.ok(put(0, "k", "a"));
        h.okRead(get(1, "k"), "zzz");
        assertThat(linearizable()).isFalse();
    }

    @Test
    void lostAcknowledgedWriteIsReported() {
        h.ok(put(0, "k", "a"));
        h.ok(put(0, "k", "b"));
        Op last = get(9, "k");
        h.okRead(last, "a");
        assertThat(Checker.lostWrite(h.ops(), last)).contains("lost acknowledged write").contains("PUT k=b");
        assertThat(Checker.check(h, Map.of("k", last))).hasSize(1);
    }

    @Test
    void finalValueFromIndeterminateWriteIsFine() {
        h.ok(put(0, "k", "a"));
        Op maybe = put(1, "k", "b");
        h.info(maybe);
        Op last = get(9, "k");
        h.okRead(last, "b");
        assertThat(Checker.check(h, Map.of("k", last))).isEmpty();
    }
}
