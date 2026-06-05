package com.vaultstream.ledgernode.raft;

import com.vaultstream.ledgernode.config.RaftProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RaftStateTest {

    @Mock
    private RaftLog raftLog;

    @Mock
    private RaftProperties raftProperties;

    private RaftState raftState;

    @BeforeEach
    void setUp() {
        when(raftProperties.getNodeId()).thenReturn("node-a");
        raftState = new RaftState(raftProperties, raftLog);
    }

    @Test
    void becomeCandidate_incrementsTermAndSetsRoleToCandidate() {
        long termBefore = raftState.getCurrentTerm(); // 0

        raftState.becomeCandidate();

        assertThat(raftState.getRole()).isEqualTo(RaftRole.CANDIDATE);
        assertThat(raftState.getCurrentTerm()).isEqualTo(termBefore + 1);
        assertThat(raftState.getVotesReceived()).isEqualTo(1);     // self-vote
        assertThat(raftState.getVotedFor()).isEqualTo("node-a");   // voted for self
    }

    @Test
    void becomeLeader_setsRoleToLeaderAndRecordsLeaderId() {
        raftState.becomeLeader();

        assertThat(raftState.getRole()).isEqualTo(RaftRole.LEADER);
        assertThat(raftState.getLeaderId()).isEqualTo("node-a");
    }

    @Test
    void becomeFollower_resetsVotedForAndUpdatesTermAndRole() {
        raftState.becomeCandidate();           // sets votedFor = "node-a", term = 1
        assertThat(raftState.getVotedFor()).isEqualTo("node-a");

        raftState.becomeFollower(5L);

        assertThat(raftState.getVotedFor()).isNull();
        assertThat(raftState.getCurrentTerm()).isEqualTo(5L);
        assertThat(raftState.getRole()).isEqualTo(RaftRole.FOLLOWER);
    }

    @Test
    void canVoteFor_returnsFalse_whenAlreadyVotedForDifferentCandidate() {
        raftState.becomeCandidate();           // votedFor = "node-a", currentTerm = 1
        // "node-b" asks for our vote — we already gave it to "node-a"
        boolean result = raftState.canVoteFor("node-b", 1L, 0L, 0L);

        assertThat(result).isFalse();
    }

    @Test
    void canVoteFor_returnsFalse_whenCandidateTermIsLowerThanCurrentTerm() {
        raftState.becomeCandidate();           // currentTerm = 1
        // candidate claims to be running for term 0 — stale
        boolean result = raftState.canVoteFor("node-b", 0L, 10L, 10L);

        assertThat(result).isFalse();
    }
}
