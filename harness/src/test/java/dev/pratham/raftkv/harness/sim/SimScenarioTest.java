package dev.pratham.raftkv.harness.sim;

import static org.assertj.core.api.Assertions.assertThat;

import dev.pratham.raftkv.kv.Command;
import dev.pratham.raftkv.kv.Response;
import dev.pratham.raftkv.raft.RaftNode;
import dev.pratham.raftkv.raft.Role;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The scenarios of spec section 9.2, each run on 3 and 5 nodes. Invariants are checked throughout. */
class SimScenarioTest {

    private static SimDriver cluster(long seed, int nodes) {
        SimCluster c = new SimCluster(seed, SimCluster.Options.defaults().withNodes(nodes));
        c.start();
        return new SimDriver(c);
    }

    private static void assertConverged(SimCluster c) {
        c.run(1_000);
        c.checkLogMatching();
        long top = c.ids().stream().filter(c::isUp).mapToLong(id -> c.raft(id).log().lastIndex()).max().orElseThrow();
        for (int id : c.ids()) {
            if (c.isUp(id)) {
                assertThat(c.raft(id).log().lastIndex()).as("log length of node %d", id).isEqualTo(top);
                assertThat(c.raft(id).lastApplied()).as("applied index of node %d", id).isEqualTo(top);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 5})
    void exactlyOneLeaderWithinOneSecondOverManySeeds(int nodes) {
        for (long seed = 1; seed <= 100; seed++) {
            SimCluster c = cluster(seed, nodes).cluster;
            assertThat(c.runUntil(() -> c.leaderCount() == 1, 1_000)).as("seed %d", seed).isTrue();
            c.run(2_000);
            assertThat(c.leaderCount()).as("seed %d", seed).isEqualTo(1);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 5})
    void leaderCrashElectsNewLeaderAndOldLeaderCatchesUp(int nodes) {
        SimDriver d = cluster(11, nodes);
        int first = d.awaitLeader(1_000);
        assertThat(d.put("a", "1", 1_000)).isTrue();

        d.cluster.crash(first);
        int second = d.awaitLeader(2_000);
        assertThat(second).isNotEqualTo(first);
        assertThat(d.put("a", "2", 2_000)).isTrue();

        d.cluster.restart(first);
        assertThat(d.put("b", "3", 2_000)).isTrue();
        assertConverged(d.cluster);
        assertThat(d.cluster.raft(first).role()).isEqualTo(Role.FOLLOWER);
        assertThat(d.get("a", 1_000)).hasValue("2");
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 5})
    void followerRestartedFromDiskCatchesUp(int nodes) {
        SimDriver d = cluster(12, nodes);
        int leader = d.awaitLeader(1_000);
        int follower = leader % nodes + 1;
        assertThat(d.put("k", "before", 1_000)).isTrue();

        d.cluster.crash(follower);
        for (int i = 0; i < 200; i++) {
            assertThat(d.put("k" + i, "v" + i, 1_000)).isTrue();
        }
        d.cluster.restart(follower);
        assertConverged(d.cluster);
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 5})
    void isolatedLeaderStepsDownAndItsUncommittedEntriesAreOverwritten(int nodes) {
        SimDriver d = cluster(13, nodes);
        int old = d.awaitLeader(1_000);
        assertThat(d.put("x", "committed", 1_000)).isTrue();

        d.cluster.network().isolate(old);
        Response[] stale = {null};
        d.cluster.clientRequest(old, new Command.Put(99, 1, "x", "lost".getBytes(StandardCharsets.UTF_8)), r -> stale[0] = r);

        assertThat(d.cluster.runUntil(() -> d.cluster.leader().filter(l -> l != old).isPresent(), 2_000)).isTrue();
        assertThat(d.put("x", "new", 2_000)).isTrue();
        d.cluster.run(500);
        assertThat(d.cluster.raft(old).role()).as("isolated leader").isNotEqualTo(Role.LEADER);
        assertThat(stale[0]).as("write sent to the isolated leader").isInstanceOf(Response.Timeout.class);
        long oldCommit = d.cluster.raft(old).commitIndex();

        d.cluster.network().heal();
        assertConverged(d.cluster);
        assertThat(d.cluster.raft(old).commitIndex()).isGreaterThan(oldCommit);
        assertThat(d.get("x", 1_000)).hasValue("new");
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 5})
    void onlyTheMajoritySideOfASplitMakesProgress(int nodes) {
        SimDriver d = cluster(14, nodes);
        int leader = d.awaitLeader(1_000);
        Set<Integer> minority = new java.util.TreeSet<>();
        for (int id = 1; minority.size() < (nodes - 1) / 2; id++) {
            minority.add(id);
        }
        minority.add(leader);
        while (minority.size() > (nodes - 1) / 2) {
            minority.remove(minority.stream().filter(i -> i != leader).findFirst().orElseThrow());
        }
        Set<Integer> majority = new java.util.TreeSet<>(d.cluster.ids());
        majority.removeAll(minority);
        d.cluster.network().partition(List.of(minority, majority));
        long[] minorityCommit = minority.stream().mapToLong(id -> d.cluster.raft(id).commitIndex()).toArray();

        for (int i = 0; i < 20; i++) {
            assertThat(d.put("m" + i, "v", 2_000)).isTrue();
        }
        int i = 0;
        for (int id : minority) {
            RaftNode n = d.cluster.raft(id);
            assertThat(n.commitIndex()).as("minority node %d commit", id).isEqualTo(minorityCommit[i++]);
            assertThat(n.role()).isNotEqualTo(Role.LEADER);
        }
        d.cluster.network().heal();
        assertConverged(d.cluster);
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 5})
    void progressContinuesWithThirtyPercentMessageLoss(int nodes) {
        SimDriver d = cluster(15, nodes);
        d.awaitLeader(1_000);
        d.cluster.network().setDropRate(0.3);
        for (int i = 0; i < 100; i++) {
            assertThat(d.put("d" + i, "v" + i, 10_000)).as("put %d", i).isTrue();
        }
        d.cluster.network().heal();
        assertConverged(d.cluster);
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 5})
    void reorderingAndDuplicationAreHarmless(int nodes) {
        SimDriver d = cluster(16, nodes);
        d.awaitLeader(1_000);
        d.cluster.network().setDuplicateRate(0.5);
        d.cluster.network().setExtraDelayMs(30);
        for (int i = 0; i < 100; i++) {
            assertThat(d.put("r" + (i % 7), "v" + i, 5_000)).isTrue();
        }
        d.cluster.network().heal();
        assertConverged(d.cluster);
        assertThat(d.get("r0", 1_000)).hasValue("v98");
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 5})
    void pausedStaleLeaderNeverAcknowledgesAWrite(int nodes) {
        SimDriver d = cluster(17, nodes);
        int old = d.awaitLeader(1_000);
        assertThat(d.put("s", "before", 1_000)).isTrue();

        d.cluster.pause(old);
        Response[] stale = {null};
        d.cluster.clientRequest(old, new Command.Put(77, 1, "s", "stale".getBytes(StandardCharsets.UTF_8)), r -> stale[0] = r);
        assertThat(d.cluster.runUntil(() -> d.cluster.leader().filter(l -> l != old).isPresent(), 2_000)).isTrue();
        assertThat(d.put("s", "after", 2_000)).isTrue();

        // The old leader wakes up still believing it leads an old term.
        d.cluster.resume(old);
        d.cluster.run(1_000);
        assertThat(stale[0]).isNotInstanceOf(Response.Ok.class);
        assertThat(d.get("s", 1_000)).hasValue("after");
        assertConverged(d.cluster);
    }
}
