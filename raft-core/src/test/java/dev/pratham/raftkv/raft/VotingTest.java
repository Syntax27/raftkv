package dev.pratham.raftkv.raft;

import static dev.pratham.raftkv.raft.TestNode.entry;
import static org.assertj.core.api.Assertions.assertThat;

import dev.pratham.raftkv.raft.message.Envelope;
import dev.pratham.raftkv.raft.message.RequestVote;
import dev.pratham.raftkv.raft.message.RequestVoteReply;
import dev.pratham.raftkv.raft.storage.PersistentState;
import java.util.List;
import org.junit.jupiter.api.Test;

class VotingTest {

    @Test
    void rejectsCandidateFromStaleTerm() {
        TestNode t = new TestNode(1, List.of(2, 3));
        t.receive(2, new RequestVote(5, 2, 0, 0));
        t.drain(RequestVoteReply.class);

        t.receive(3, new RequestVote(4, 3, 10, 4));

        RequestVoteReply reply = t.last(RequestVoteReply.class);
        assertThat(reply.voteGranted()).isFalse();
        assertThat(reply.term()).isEqualTo(5);
    }

    @Test
    void rejectsCandidateWithOlderLastTerm() {
        TestNode t = new TestNode(RaftConfig.of(1, List.of(2, 3)), List.of(entry(1, 1), entry(3, 2)));

        t.receive(2, new RequestVote(4, 2, 5, 2));

        assertThat(t.last(RequestVoteReply.class).voteGranted()).isFalse();
    }

    @Test
    void rejectsCandidateWithShorterLogInSameTerm() {
        TestNode t = new TestNode(RaftConfig.of(1, List.of(2, 3)), List.of(entry(1, 1), entry(2, 2), entry(2, 3)));

        t.receive(2, new RequestVote(3, 2, 2, 2));

        assertThat(t.last(RequestVoteReply.class).voteGranted()).isFalse();
    }

    @Test
    void grantsVoteToUpToDateCandidate() {
        TestNode t = new TestNode(RaftConfig.of(1, List.of(2, 3)), List.of(entry(1, 1), entry(2, 2)));

        t.receive(2, new RequestVote(3, 2, 2, 2));

        RequestVoteReply reply = t.last(RequestVoteReply.class);
        assertThat(reply.voteGranted()).isTrue();
        assertThat(reply.term()).isEqualTo(3);
    }

    @Test
    void votesAtMostOncePerTerm() {
        TestNode t = new TestNode(1, List.of(2, 3, 4, 5));

        t.receive(2, new RequestVote(1, 2, 0, 0));
        t.receive(3, new RequestVote(1, 3, 0, 0));
        t.receive(2, new RequestVote(1, 2, 0, 0));

        List<RequestVoteReply> replies = t.drain(RequestVoteReply.class);
        assertThat(replies).extracting(RequestVoteReply::voteGranted).containsExactly(true, false, true);
    }

    @Test
    void voteIsPersistedBeforeTheReplyLeaves() {
        TestNode t = new TestNode(1, List.of(2, 3));
        t.node.handle(new Envelope(2, 1, 0, new RequestVote(1, 2, 0, 0)));

        // Nothing is sent until flush, and by then the vote is already on "disk".
        assertThat(t.sent).isEmpty();
        assertThat(t.meta.load()).isEqualTo(new PersistentState(1, 2));
        t.node.flush();
        assertThat(t.last(RequestVoteReply.class).voteGranted()).isTrue();
    }

    @Test
    void restartedNodeRemembersItsVote() {
        TestNode first = new TestNode(1, List.of(2, 3));
        first.receive(2, new RequestVote(1, 2, 0, 0));

        TestNode restarted = new TestNode(RaftConfig.of(1, List.of(2, 3)), List.of(), first.meta.load());
        restarted.receive(3, new RequestVote(1, 3, 0, 0));

        assertThat(restarted.last(RequestVoteReply.class).voteGranted()).isFalse();
    }

    @Test
    void electionTimeoutStartsElectionAndMajorityMakesLeader() {
        TestNode t = new TestNode(1, List.of(2, 3));

        t.expireElectionTimer();

        assertThat(t.node.role()).isEqualTo(Role.CANDIDATE);
        assertThat(t.drain(RequestVote.class)).hasSize(2).allSatisfy(rv -> assertThat(rv.term()).isEqualTo(1));

        t.receive(2, new RequestVoteReply(1, true));

        assertThat(t.node.role()).isEqualTo(Role.LEADER);
        assertThat(t.log.lastIndex()).isEqualTo(1);
        assertThat(t.log.get(1).isNoop()).isTrue();
    }

    @Test
    void higherTermInAnyMessageTurnsLeaderIntoFollower() {
        TestNode t = new TestNode(1, List.of(2, 3));
        t.expireElectionTimer();
        t.receive(2, new RequestVoteReply(1, true));
        assertThat(t.node.role()).isEqualTo(Role.LEADER);

        t.receive(3, new RequestVoteReply(7, false));

        assertThat(t.node.role()).isEqualTo(Role.FOLLOWER);
        assertThat(t.node.currentTerm()).isEqualTo(7);
        assertThat(t.meta.load()).isEqualTo(new PersistentState(7, -1));
    }
}
