package dev.pratham.raftkv.raft;

import static dev.pratham.raftkv.raft.TestNode.command;
import static dev.pratham.raftkv.raft.TestNode.entry;
import static org.assertj.core.api.Assertions.assertThat;

import dev.pratham.raftkv.raft.message.AppendEntries;
import dev.pratham.raftkv.raft.message.AppendEntriesReply;
import dev.pratham.raftkv.raft.message.RequestVoteReply;
import dev.pratham.raftkv.raft.storage.PersistentState;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class LeaderTest {

    /** Makes node 1 leader of {1,2,3} in term {@code term}, on top of {@code log}. */
    private static TestNode leader(long term, List<LogEntry> log, PlantedBugs bugs) {
        TestNode t = new TestNode(RaftConfig.of(1, List.of(2, 3)).withBugs(bugs), log, new PersistentState(term - 1, -1));
        t.expireElectionTimer();
        t.receive(2, new RequestVoteReply(term, true));
        assertThat(t.node.role()).isEqualTo(Role.LEADER);
        assertThat(t.node.currentTerm()).isEqualTo(term);
        t.sent.clear();
        return t;
    }

    @Test
    void doesNotCommitEntryFromEarlierTermByCounting() {
        // Figure 8 (c): leader of term 4 holds an entry from term 2 that is now on a majority.
        TestNode t = leader(4, List.of(entry(1, 1), entry(2, 2)), PlantedBugs.NONE);
        long noopIndex = t.log.lastIndex();
        assertThat(noopIndex).isEqualTo(3);

        t.receive(2, 1, AppendEntriesReply.success(4, 2));

        assertThat(t.node.commitIndex()).isZero();

        t.receive(2, 1, AppendEntriesReply.success(4, 3));

        assertThat(t.node.commitIndex()).isEqualTo(3);
        assertThat(t.applied).extracting(LogEntry::index).containsExactly(1L, 2L);
    }

    @Test
    void plantedFigure8BugCommitsByCounting() {
        TestNode t = leader(4, List.of(entry(1, 1), entry(2, 2)), new PlantedBugs(true, false, false));

        t.receive(2, 1, AppendEntriesReply.success(4, 2));

        assertThat(t.node.commitIndex()).isEqualTo(2);
    }

    @Test
    void proposalCompletesWhenCommittedOnMajority() {
        TestNode t = leader(1, List.of(), PlantedBugs.NONE);
        List<Outcome> outcomes = new ArrayList<>();

        t.node.propose(command("x"), outcomes::add);
        t.node.flush();
        assertThat(outcomes).isEmpty();
        // The noop from the election is still in flight to both followers; x goes out once a
        // follower acknowledges it.
        assertThat(t.drain(AppendEntries.class)).isEmpty();
        t.receive(3, 0, AppendEntriesReply.success(1, 1));
        AppendEntries sent = t.last(AppendEntries.class);
        assertThat(sent.entries()).extracting(LogEntry::index).containsExactly(2L);
        assertThat(outcomes).isEmpty();

        t.receive(3, 0, AppendEntriesReply.success(1, 2));

        assertThat(outcomes).hasSize(1);
        Outcome.Committed committed = (Outcome.Committed) outcomes.getFirst();
        assertThat(new String(committed.result(), StandardCharsets.UTF_8)).isEqualTo("applied-2");
    }

    @Test
    void fastBacktrackingSkipsConflictingTerm() {
        List<LogEntry> log = new ArrayList<>();
        log.add(entry(1, 1));
        for (int i = 2; i <= 10; i++) {
            log.add(entry(3, i));
        }
        TestNode t = leader(5, log, PlantedBugs.NONE);

        // Follower 2 has term-2 entries from index 2 on, which the leader never had.
        t.receive(2, 0, AppendEntriesReply.conflict(5, 2, 2));

        AppendEntries retry = t.last(AppendEntries.class);
        assertThat(retry.prevLogIndex()).isEqualTo(1);
        assertThat(retry.entries()).first().isEqualTo(entry(3, 2));
    }

    @Test
    void stepsDownWithoutContactFromMajority() {
        TestNode t = leader(1, List.of(), PlantedBugs.NONE);
        List<Outcome> outcomes = new ArrayList<>();
        t.node.propose(command("x"), outcomes::add);

        t.advance(350);

        assertThat(t.node.role()).isEqualTo(Role.FOLLOWER);
        assertThat(outcomes).containsExactly(new Outcome.Unknown());
    }

    @Test
    void readIndexWaitsForHeartbeatRoundFromMajority() {
        TestNode t = leader(1, List.of(), PlantedBugs.NONE);
        t.receive(2, 0, AppendEntriesReply.success(1, 1)); // commits the noop
        t.sent.clear();
        List<Outcome> outcomes = new ArrayList<>();

        t.node.read(() -> command("value"), outcomes::add);
        t.node.flush();
        AppendEntries round = t.last(AppendEntries.class);
        assertThat(outcomes).isEmpty();

        // An ack for an older round does not count.
        t.receive(2, 0, AppendEntriesReply.success(1, 1));
        assertThat(outcomes).isEmpty();

        t.receive(3, 1, AppendEntriesReply.success(1, 1));
        assertThat(outcomes).hasSize(1);
        assertThat(round.leaderCommit()).isEqualTo(1);
    }
}
