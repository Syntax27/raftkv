package dev.pratham.raftkv.harness.sim;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.stream.LongStream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Randomized chaos: 200 seeds x 30 s of virtual time on 3 nodes, plus 20 seeds on 5 nodes. A
 * failure prints the seed; {@code -Dseed=N} reruns exactly that seed, and {@code -Dchaos.seeds=N}
 * changes how many run.
 */
class SimChaosTest {

    static LongStream seeds() {
        String one = System.getProperty("seed");
        if (one != null) {
            return LongStream.of(Long.parseLong(one));
        }
        return LongStream.rangeClosed(1, Long.getLong("chaos.seeds", 200));
    }

    static LongStream fiveNodeSeeds() {
        String one = System.getProperty("seed");
        if (one != null) {
            return LongStream.of(Long.parseLong(one));
        }
        return LongStream.rangeClosed(1_001, 1_000 + Math.max(1, Long.getLong("chaos.seeds", 200) / 10));
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void threeNodes(long seed) {
        ChaosRunner.Result result = ChaosRunner.run(ChaosRunner.Config.defaults(seed).withDuration(duration()));
        assertThat(result.passed()).as(result.report()).isTrue();
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("fiveNodeSeeds")
    void fiveNodes(long seed) {
        ChaosRunner.Result result = ChaosRunner.run(ChaosRunner.Config.defaults(seed).withNodes(5).withDuration(duration()));
        assertThat(result.passed()).as(result.report()).isTrue();
    }

    private static long duration() {
        return Long.getLong("chaos.durationMs", 30_000);
    }
}
