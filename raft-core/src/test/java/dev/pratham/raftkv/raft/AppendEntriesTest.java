package dev.pratham.raftkv.raft;

import static dev.pratham.raftkv.raft.TestNode.entry;
import static org.assertj.core.api.Assertions.assertThat;

import dev.pratham.raftkv.raft.message.AppendEntries;
import dev.pratham.raftkv.raft.message.AppendEntriesReply;
import java.util.List;
import org.junit.jupiter.api.Test;

class AppendEntriesTest {

    private static AppendEntries ae(long term, long prevIndex, long prevTerm, List<LogEntry> entries, long commit) {
        return new AppendEntries(term, 2, prevIndex, prevTerm, entries, commit);
    }

    @Test
    void rejectsWhenFollowerIsMissingPrevEntry() {
        TestNode t = new TestNode(RaftConfig.of(1, List.of(2, 3)), List.of(entry(1, 1)));

        t.receive(2, ae(2, 5, 2, List.of(entry(2, 6)), 0));

        AppendEntriesReply reply = t.last(AppendEntriesReply.class);
        assertThat(reply.success()).isFalse();
        assertThat(reply.conflictTerm()).isZero();
        assertThat(reply.conflictIndex()).isEqualTo(2);
    }

    @Test
    void rejectsOnTermMismatchAndReportsFirstIndexOfConflictingTerm() {
        TestNode t = new TestNode(RaftConfig.of(1, List.of(2, 3)),
                List.of(entry(1, 1), entry(2, 2), entry(2, 3), entry(2, 4)));

        t.receive(2, ae(3, 4, 3, List.of(), 0));

        AppendEntriesReply reply = t.last(AppendEntriesReply.class);
        assertThat(reply.success()).isFalse();
        assertThat(reply.conflictTerm()).isEqualTo(2);
        assertThat(reply.conflictIndex()).isEqualTo(2);
        assertThat(t.log.lastIndex()).isEqualTo(4);
    }

    @Test
    void truncatesConflictingSuffixAndAppends() {
        TestNode t = new TestNode(RaftConfig.of(1, List.of(2, 3)),
                List.of(entry(1, 1), entry(2, 2), entry(2, 3)));

        t.receive(2, ae(3, 1, 1, List.of(entry(3, 2)), 0));

        assertThat(t.last(AppendEntriesReply.class).success()).isTrue();
        assertThat(t.log.lastIndex()).isEqualTo(2);
        assertThat(t.log.get(2)).isEqualTo(entry(3, 2));
    }

    @Test
    void duplicateAndDelayedMessagesDoNotTruncate() {
        TestNode t = new TestNode(2, List.of(1, 3));
        AppendEntries shortMessage = ae(1, 0, 0, List.of(entry(1, 1)), 0);
        AppendEntries longMessage = ae(1, 0, 0, List.of(entry(1, 1), entry(1, 2), entry(1, 3)), 0);

        t.receive(1, longMessage);
        t.receive(1, shortMessage); // arrives late
        t.receive(1, longMessage); // duplicate

        assertThat(t.log.lastIndex()).isEqualTo(3);
        assertThat(t.drain(AppendEntriesReply.class)).extracting(AppendEntriesReply::matchIndex).containsExactly(3L, 1L, 3L);
    }

    @Test
    void commitIndexFollowsLeaderButNotPastLastNewEntry() {
        TestNode t = new TestNode(2, List.of(1, 3));

        t.receive(1, ae(1, 0, 0, List.of(entry(1, 1), entry(1, 2)), 10));

        assertThat(t.node.commitIndex()).isEqualTo(2);
        assertThat(t.applied).extracting(LogEntry::index).containsExactly(1L, 2L);
    }

    @Test
    void staleLeaderIsRejectedWithCurrentTerm() {
        TestNode t = new TestNode(2, List.of(1, 3));
        t.receive(1, ae(5, 0, 0, List.of(), 0));

        t.receive(3, ae(4, 0, 0, List.of(entry(4, 1)), 0));

        AppendEntriesReply reply = t.last(AppendEntriesReply.class);
        assertThat(reply.success()).isFalse();
        assertThat(reply.term()).isEqualTo(5);
        assertThat(t.log.lastIndex()).isZero();
    }

    @Test
    void followerSyncsLogBeforeAcknowledging() {
        TestNode t = new TestNode(2, List.of(1, 3));

        t.receive(1, ae(1, 0, 0, List.of(entry(1, 1)), 0));
        t.log.crash(new java.util.Random(3));

        assertThat(t.last(AppendEntriesReply.class).success()).isTrue();
        assertThat(t.log.lastIndex()).isEqualTo(1);
    }
}
