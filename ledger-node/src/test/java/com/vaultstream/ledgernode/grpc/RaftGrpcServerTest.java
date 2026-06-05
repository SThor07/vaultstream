package com.vaultstream.ledgernode.grpc;

import static com.vaultstream.ledgernode.grpc.RaftProto.AppendEntriesRequest;
import static com.vaultstream.ledgernode.grpc.RaftProto.AppendEntriesResponse;
import static com.vaultstream.ledgernode.grpc.RaftProto.VoteRequest;
import static com.vaultstream.ledgernode.grpc.RaftProto.VoteResponse;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.vaultstream.ledgernode.config.RaftProperties;
import com.vaultstream.ledgernode.raft.ElectionTimer;
import com.vaultstream.ledgernode.raft.RaftCoordinator;
import com.vaultstream.ledgernode.raft.RaftLog;
import com.vaultstream.ledgernode.raft.RaftState;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * Tests gRPC service handler logic directly (no real network).
 * @PostConstruct startServer() is not called — Mockito does not trigger Spring lifecycle.
 */
@ExtendWith(MockitoExtension.class)
class RaftGrpcServerTest {

    @Mock private RaftState      raftState;
    @Mock private RaftLog        raftLog;
    @Mock private RaftCoordinator raftCoordinator;
    @Mock private ElectionTimer  electionTimer;
    @Mock private RaftProperties raftProperties;

    @SuppressWarnings("unchecked")
    @Mock private StreamObserver<VoteResponse>          voteObserver;
    @SuppressWarnings("unchecked")
    @Mock private StreamObserver<AppendEntriesResponse> appendObserver;

    @Captor private ArgumentCaptor<VoteResponse>          voteCaptor;
    @Captor private ArgumentCaptor<AppendEntriesResponse> appendCaptor;

    private RaftGrpcServer server;

    @BeforeEach
    void setUp() {
        server = new RaftGrpcServer(raftState, raftLog, raftCoordinator, electionTimer, raftProperties);
    }

    // ── RequestVote ───────────────────────────────────────────────────────────

    @Test
    void requestVote_lowerTermRequest_returnsVoteNotGranted() {
        when(raftState.getCurrentTerm()).thenReturn(5L);
        when(raftState.canVoteFor("node-b", 3L, 1L, 2L)).thenReturn(false);

        VoteRequest request = VoteRequest.newBuilder()
                .setCandidateId("node-b")
                .setTerm(3L)
                .setLastLogIndex(1L)
                .setLastLogTerm(2L)
                .build();

        server.requestVote(request, voteObserver);

        verify(voteObserver).onNext(voteCaptor.capture());
        assertThat(voteCaptor.getValue().getVoteGranted()).isFalse();
        assertThat(voteCaptor.getValue().getTerm()).isEqualTo(5L);
        verify(voteObserver).onCompleted();
        verify(electionTimer, never()).resetTimer();
    }

    // ── AppendEntries (heartbeat) ─────────────────────────────────────────────

    @Test
    void appendEntries_emptyEntriesHeartbeat_returnsSuccessAndResetsTimer() {
        when(raftState.getCurrentTerm()).thenReturn(1L);

        AppendEntriesRequest request = AppendEntriesRequest.newBuilder()
                .setLeaderId("node-a")
                .setTerm(1L)
                .setPrevLogIndex(0L)
                .setPrevLogTerm(0L)
                .setLeaderCommit(0L)
                // no entries = heartbeat
                .build();

        server.appendEntries(request, appendObserver);

        verify(appendObserver).onNext(appendCaptor.capture());
        assertThat(appendCaptor.getValue().getSuccess()).isTrue();
        assertThat(appendCaptor.getValue().getTerm()).isEqualTo(1L);
        verify(electionTimer).resetTimer();
        verify(raftCoordinator).receiveHeartbeat("node-a", 1L);
        verify(appendObserver).onCompleted();
    }
}
