package dev.pratham.raftkv.harness.sim;

import static org.assertj.core.api.Assertions.assertThat;

import dev.pratham.raftkv.harness.sim.SimCluster.SimulationFailure;
import dev.pratham.raftkv.kv.Command;
import dev.pratham.raftkv.raft.PlantedBugs;
import dev.pratham.raftkv.raft.Role;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/**
 * Proves the harness is worth something: with each of three classic Raft bugs planted, it must
 * report a violation, and with the bug removed the exact same schedule must pass.
 *
 * <p>The fsync bug is found by the ordinary randomized chaos run. The other two need a specific
 * interleaving that random faults rarely produce, so they get a scripted schedule (still with
 * random timing, swept over seeds).
 */
class PlantedBugTest {

    private static final PlantedBugs FIGURE_8 = new PlantedBugs(true, false, false);
    private static final PlantedBugs FORGET_VOTE = new PlantedBugs(false, true, false);
    private static final PlantedBugs ACK_BEFORE_FSYNC = new PlantedBugs(false, false, true);

    // ---------------------------------------------------------------- fsync before ack

    @Test
    void randomChaosCatchesAckBeforeFsync() {
        Optional<ChaosRunner.Result> caught = firstFailingSeed(ACK_BEFORE_FSYNC, 50);
        assertThat(caught).as("violation within 50 seeds").isPresent();
        System.out.println("ack-before-fsync caught by random chaos:\n" + caught.get().report());

        long seed = caught.get().config().seed();
        assertThat(ChaosRunner.run(ChaosRunner.Config.defaults(seed)).passed()).as("same seed without the bug").isTrue();
    }

    private static Optional<ChaosRunner.Result> firstFailingSeed(PlantedBugs bugs, int seeds) {
        for (long seed = 1; seed <= seeds; seed++) {
            ChaosRunner.Result r = ChaosRunner.run(ChaosRunner.Config.defaults(seed).withBugs(bugs));
            if (!r.passed()) {
                return Optional.of(r);
            }
        }
        return Optional.empty();
    }

    // ---------------------------------------------------------------- Figure 8

    @Test
    void figure8ScheduleCatchesCommittingPriorTermEntriesByCounting() {
        int caught = 0;
        for (long seed = 1; seed <= 20; seed++) {
            assertThat(figure8(seed, PlantedBugs.NONE)).as("seed %d without the bug", seed).isEmpty();
            if (figure8(seed, FIGURE_8).isPresent()) {
                caught++;
            }
        }
        System.out.println("Figure 8 bug caught on " + caught + "/20 seeds");
        assertThat(caught).isGreaterThan(10);
    }

    /**
     * The Figure 8 interleaving on 5 nodes. A new leader always appends a no-op, and with normal
     * batching the old-term entry and the no-op travel in the same AppendEntries, so they are
     * acknowledged together and the buggy shortcut never matters. One entry per AppendEntries
     * (equivalently: a follower more than a full batch behind) opens the window again.
     */
    private static Optional<String> figure8(long seed, PlantedBugs bugs) {
        SimCluster c = new SimCluster(seed, SimCluster.Options.defaults().withNodes(5).withBugs(bugs).withMaxEntriesPerAppend(1));
        SimDriver d = new SimDriver(c);
        SimTransport net = c.network();
        try {
            c.start();
            int s1 = d.awaitLeader(1_000);
            c.run(200);
            List<Integer> others = new ArrayList<>(c.ids());
            others.remove(Integer.valueOf(s1));
            int s2 = others.removeFirst();
            Set<Integer> rest = new TreeSet<>(others);

            // (a) s1 gets entry E into its log and s2's, and nowhere else.
            net.partition(List.of(Set.of(s1, s2), rest));
            long eIndex = c.raft(s1).log().lastIndex() + 1;
            c.clientRequest(s1, new Command.Put(1, 1, "x", "E".getBytes(StandardCharsets.UTF_8)), r -> {});
            assertThat(c.runUntil(() -> c.raft(s2).log().lastIndex() >= eIndex, 1_000)).isTrue();
            c.crash(s1);

            // (b) The other three elect a leader, which writes its no-op at E's index and dies
            // before telling anyone.
            net.heal();
            net.isolate(s2);
            net.isolate(s1);
            assertThat(c.runUntil(() -> leaderAmong(c, rest).isPresent(), 3_000)).isTrue();
            int s5 = leaderAmong(c, rest).orElseThrow();
            net.isolate(s5);
            c.crash(s5);
            rest.remove(s5);

            // (c) s1 comes back and wins (its log is longest). It replicates E to a majority, but
            // its own no-op only to s2. Cut it off the moment it believes E is committed.
            net.heal();
            net.isolate(s5);
            c.restart(s1);
            Set<Integer> live = new TreeSet<>(rest);
            live.add(s1);
            live.add(s2);
            assertThat(c.runUntil(() -> leaderAmong(c, live).isPresent(), 3_000)).isTrue();
            int s3 = leaderAmong(c, live).orElseThrow();
            c.runUntil(() -> c.raft(s3).commitIndex() >= eIndex || c.raft(s3).role() != Role.LEADER, 3_000);
            net.isolate(s3);
            c.crash(s3);

            // (d) s5 returns. Its log ends in a newer term than E, so nodes holding E as their
            // last entry vote for it, and it overwrites E. The one other node holding s3's no-op
            // would win the race instead, so it is partitioned away.
            int withNoop = s3 == s1 ? s2 : s1;
            net.heal();
            net.isolate(s3);
            net.isolate(withNoop);
            c.restart(s5);
            c.run(3_000);
            c.checkLogMatching();
            return Optional.empty();
        } catch (SimulationFailure failure) {
            return Optional.of(failure.getMessage());
        }
    }

    private static Optional<Integer> leaderAmong(SimCluster c, Set<Integer> ids) {
        return ids.stream().filter(c::isUp).filter(id -> c.raft(id).role() == Role.LEADER).findFirst();
    }

    // ---------------------------------------------------------------- votedFor persistence

    @Test
    void restartScheduleCatchesForgottenVote() {
        int caught = 0;
        for (long seed = 1; seed <= 20; seed++) {
            assertThat(doubleVote(seed, PlantedBugs.NONE)).as("seed %d without the bug", seed).isEmpty();
            if (doubleVote(seed, FORGET_VOTE).isPresent()) {
                caught++;
            }
        }
        System.out.println("forgotten-vote bug caught on " + caught + "/20 seeds");
        assertThat(caught).isGreaterThan(10);
    }

    /**
     * Two followers, a and b, stop hearing the leader c and campaign in the same term. c votes
     * for whichever asks first, then crashes and restarts before the other request (on a slow
     * link) arrives. A node that forgot its vote grants it again: two leaders in one term.
     */
    private static Optional<String> doubleVote(long seed, PlantedBugs bugs) {
        SimCluster c = new SimCluster(seed, SimCluster.Options.defaults().withBugs(bugs));
        SimDriver d = new SimDriver(c);
        SimTransport net = c.network();
        try {
            c.start();
            int voter = d.awaitLeader(1_000);
            c.run(200);
            List<Integer> candidates = c.ids().stream().filter(id -> id != voter).toList();
            int a = candidates.get(0);
            int b = candidates.get(1);
            long term = c.raft(voter).currentTerm();

            net.block(a, b);
            net.setLinkDelay(b, voter, 120);
            // Restarting the leader stops its heartbeats; a and b time out and campaign.
            c.crash(voter);
            c.restart(voter);
            boolean someoneWon = c.runUntil(
                    () -> candidates.stream().anyMatch(id -> c.raft(id).role() == Role.LEADER && c.raft(id).currentTerm() > term),
                    1_000);
            if (someoneWon) {
                // Keep the winner's no-op away from the voter; otherwise the voter's log would be
                // newer than the loser's and the up-to-date check alone would refuse the vote.
                int winner = candidates.stream().filter(id -> c.raft(id).role() == Role.LEADER).findFirst().orElseThrow();
                net.isolate(winner);
                c.crash(voter);
                c.restart(voter);
            }
            c.run(1_000);
            return Optional.empty();
        } catch (SimulationFailure failure) {
            return Optional.of(failure.getMessage());
        }
    }
}
