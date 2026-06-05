package com.vaultstream.ledgernode.grpc;

import static com.vaultstream.ledgernode.grpc.RaftProto.AppendEntriesRequest;
import static com.vaultstream.ledgernode.grpc.RaftProto.AppendEntriesResponse;
import static com.vaultstream.ledgernode.grpc.RaftProto.LogEntryProto;
import static com.vaultstream.ledgernode.grpc.RaftProto.VoteRequest;
import static com.vaultstream.ledgernode.grpc.RaftProto.VoteResponse;

import com.vaultstream.ledgernode.config.RaftProperties;
import com.vaultstream.ledgernode.raft.ElectionTimer;
import com.vaultstream.ledgernode.raft.LogEntry;
import com.vaultstream.ledgernode.raft.RaftCoordinator;
import com.vaultstream.ledgernode.raft.RaftLog;
import com.vaultstream.ledgernode.raft.RaftState;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class RaftGrpcServer extends RaftServiceGrpc.RaftServiceImplBase {

    private final RaftState      raftState;
    private final RaftLog        raftLog;
    private final RaftCoordinator coordinator;
    private final ElectionTimer  electionTimer;
    private final RaftProperties raftProperties;

    private Server server;

    public RaftGrpcServer(RaftState raftState,
                           RaftLog raftLog,
                           RaftCoordinator coordinator,
                           ElectionTimer electionTimer,
                           RaftProperties raftProperties) {
        this.raftState      = raftState;
        this.raftLog        = raftLog;
        this.coordinator    = coordinator;
        this.electionTimer  = electionTimer;
        this.raftProperties = raftProperties;
    }

    // ── RequestVote RPC ───────────────────────────────────────────────────────

    @Override
    public void requestVote(VoteRequest request, StreamObserver<VoteResponse> observer) {
        long requestTerm = request.getTerm();
        long currentTerm = raftState.getCurrentTerm();

        // Higher-term candidate forces us to step down (§5.1)
        if (requestTerm > currentTerm) {
            raftState.becomeFollower(requestTerm);
            currentTerm = requestTerm;
        }

        boolean granted = raftState.canVoteFor(
                request.getCandidateId(), requestTerm,
                request.getLastLogIndex(), request.getLastLogTerm());

        if (granted) {
            raftState.grantVoteTo(request.getCandidateId());
            electionTimer.resetTimer();
            log.info("Node {} granted vote to {} for term {}",
                    raftState.getNodeId(), request.getCandidateId(), requestTerm);
        } else {
            log.debug("Node {} denied vote to {} for term {} (currentTerm={}, votedFor={})",
                    raftState.getNodeId(), request.getCandidateId(), requestTerm,
                    currentTerm, raftState.getVotedFor());
        }

        observer.onNext(VoteResponse.newBuilder()
                .setTerm(raftState.getCurrentTerm())
                .setVoteGranted(granted)
                .build());
        observer.onCompleted();
    }

    // ── AppendEntries RPC ─────────────────────────────────────────────────────

    @Override
    public void appendEntries(AppendEntriesRequest request, StreamObserver<AppendEntriesResponse> observer) {
        long requestTerm = request.getTerm();
        long currentTerm = raftState.getCurrentTerm();

        // Reject stale leaders (§5.1)
        if (requestTerm < currentTerm) {
            observer.onNext(AppendEntriesResponse.newBuilder()
                    .setTerm(currentTerm)
                    .setSuccess(false)
                    .build());
            observer.onCompleted();
            return;
        }

        // Valid message from current leader — reset election timeout first
        electionTimer.resetTimer();
        coordinator.receiveHeartbeat(request.getLeaderId(), requestTerm);

        // Empty entries == heartbeat, accept immediately
        if (request.getEntriesList().isEmpty()) {
            observer.onNext(AppendEntriesResponse.newBuilder()
                    .setTerm(raftState.getCurrentTerm())
                    .setSuccess(true)
                    .build());
            observer.onCompleted();
            return;
        }

        // Log consistency check on prevLogIndex / prevLogTerm (§5.3)
        long prevLogIndex = request.getPrevLogIndex();
        if (prevLogIndex > 0) {
            LogEntry existing = raftLog.get(prevLogIndex);
            if (existing == null || existing.getTerm() != request.getPrevLogTerm()) {
                raftLog.truncateFrom(prevLogIndex + 1);
                log.warn("Node {} log mismatch at prevLogIndex={} — truncating and rejecting",
                        raftState.getNodeId(), prevLogIndex);
                observer.onNext(AppendEntriesResponse.newBuilder()
                        .setTerm(raftState.getCurrentTerm())
                        .setSuccess(false)
                        .build());
                observer.onCompleted();
                return;
            }
        }

        // Append new entries
        for (LogEntryProto proto : request.getEntriesList()) {
            raftLog.append(LogEntry.builder()
                    .term(proto.getTerm())
                    .index(proto.getIndex())
                    .command(proto.getCommand())
                    .build());
        }
        log.debug("Node {} appended {} entries, lastIndex={}",
                raftState.getNodeId(), request.getEntriesCount(), raftLog.lastIndex());

        // Advance commit index to min(leaderCommit, lastIndex) (§5.3)
        long leaderCommit = request.getLeaderCommit();
        if (leaderCommit > raftState.getCommitIndex()) {
            raftState.advanceCommitIndex(Math.min(leaderCommit, raftLog.lastIndex()));
        }

        observer.onNext(AppendEntriesResponse.newBuilder()
                .setTerm(raftState.getCurrentTerm())
                .setSuccess(true)
                .build());
        observer.onCompleted();
    }

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    @PostConstruct
    public void startServer() {
        int port = raftProperties.getGrpcPort();
        try {
            server = ServerBuilder.forPort(port)
                    .addService(this)
                    .build()
                    .start();
            log.info("gRPC RAFT server started on port {} for node {}", port, raftState.getNodeId());
            Runtime.getRuntime().addShutdownHook(
                    new Thread(() -> server.shutdown(), "grpc-shutdown-hook"));
        } catch (Exception e) {
            throw new IllegalStateException("Failed to start gRPC server on port " + port, e);
        }
    }

    @PreDestroy
    public void stopServer() {
        if (server != null) {
            server.shutdown();
            log.info("gRPC server stopped for node {}", raftState.getNodeId());
        }
    }
}
