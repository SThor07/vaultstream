package com.vaultstream.ledgernode.raft;

import static com.vaultstream.ledgernode.grpc.RaftProto.AppendEntriesRequest;
import static com.vaultstream.ledgernode.grpc.RaftProto.AppendEntriesResponse;
import static com.vaultstream.ledgernode.grpc.RaftProto.LogEntryProto;
import static com.vaultstream.ledgernode.grpc.RaftProto.VoteRequest;
import static com.vaultstream.ledgernode.grpc.RaftProto.VoteResponse;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vaultstream.ledgernode.config.RaftProperties;
import com.vaultstream.ledgernode.grpc.RaftGrpcClient;
import com.vaultstream.ledgernode.model.CommittedPaymentRecord;
import com.vaultstream.ledgernode.service.PaymentPersistenceService;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Central RAFT orchestrator — election, heartbeat, and log replication.
 *
 * Peer quorum formula: majority = floor(clusterSize / 2) + 1
 * ElectionTimer calls startElection(); RaftGrpcServer calls receiveHeartbeat().
 */
@Slf4j
@Component
public class RaftCoordinator {

    private final RaftState                 state;
    private final RaftLog                   raftLog;
    private final ElectionTimer             electionTimer;
    private final RaftGrpcClient            grpcClient;
    private final RaftProperties            raftProperties;
    private final PaymentPersistenceService persistenceService;
    private final ObjectMapper              objectMapper;
    private final List<String>              peerAddresses;

    private final ScheduledExecutorService heartbeatScheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "raft-heartbeat");
                t.setDaemon(true);
                return t;
            });

    public RaftCoordinator(RaftState state,
                            RaftLog raftLog,
                            ElectionTimer electionTimer,
                            RaftGrpcClient grpcClient,
                            RaftProperties raftProperties,
                            PaymentPersistenceService persistenceService,
                            ObjectMapper objectMapper) {
        this.state              = state;
        this.raftLog            = raftLog;
        this.electionTimer      = electionTimer;
        this.grpcClient         = grpcClient;
        this.raftProperties     = raftProperties;
        this.persistenceService = persistenceService;
        this.objectMapper       = objectMapper;
        this.peerAddresses      = Arrays.stream(raftProperties.getPeers().split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    // ── Election ──────────────────────────────────────────────────────────────

    public void startElection() {
        state.becomeCandidate();
        long   term   = state.getCurrentTerm();
        String nodeId = state.getNodeId();
        log.info("Node {} starting election for term {}", nodeId, term);

        VoteRequest voteReq = VoteRequest.newBuilder()
                .setCandidateId(nodeId)
                .setTerm(term)
                .setLastLogIndex(raftLog.lastIndex())
                .setLastLogTerm(raftLog.lastTerm())
                .build();

        for (String peer : peerAddresses) {
            VoteResponse resp = grpcClient.requestVote(peer, voteReq);

            if (resp.getTerm() > state.getCurrentTerm()) {
                log.info("Node {} stepping down — peer {} has higher term {}",
                        nodeId, peer, resp.getTerm());
                state.becomeFollower(resp.getTerm());
                return;
            }
            if (resp.getVoteGranted() && resp.getTerm() == term) {
                state.incrementVotesReceived();
                log.debug("Node {} received vote from {} (total={}/{})",
                        nodeId, peer, state.getVotesReceived(), peerAddresses.size() + 1);
            }
        }

        int clusterSize = peerAddresses.size() + 1;
        int majority    = clusterSize / 2 + 1;
        if (state.getVotesReceived() >= majority) {
            state.becomeLeader();
            log.info("Node {} became LEADER for term {}", nodeId, term);
            startHeartbeats();
        } else {
            log.debug("Node {} lost election (votes={}/{})", nodeId,
                    state.getVotesReceived(), majority);
        }
    }

    // ── Heartbeat ─────────────────────────────────────────────────────────────

    /** Called by RaftGrpcServer on every valid AppendEntries (including empty heartbeats). */
    public void receiveHeartbeat(String leaderId, long term) {
        if (term >= state.getCurrentTerm()) {
            state.becomeFollower(term);
            state.setLeaderId(leaderId);
            electionTimer.resetTimer();
            log.debug("Node {} accepted heartbeat from leader {} term {}",
                    state.getNodeId(), leaderId, term);
        }
    }

    // ── Log replication ───────────────────────────────────────────────────────

    /**
     * Append a payment command and replicate to a quorum of peers.
     *
     * @return NOT_LEADER if this node is not the current leader (caller should
     *         redirect to {@link RaftState#getLeaderId()}), COMMITTED on quorum
     *         ack, or FAILED if replication did not reach majority.
     */
    public AppendResult appendEntry(String paymentJson) {
        if (state.getRole() != RaftRole.LEADER) {
            log.warn("Node {} is not LEADER — redirect to {}", state.getNodeId(), state.getLeaderId());
            return AppendResult.NOT_LEADER;
        }

        LogEntry entry = LogEntry.builder()
                .term(state.getCurrentTerm())
                .index(raftLog.lastIndex() + 1)
                .command(paymentJson)
                .build();
        raftLog.append(entry);
        log.info("Leader {} appended entry index={} term={}",
                state.getNodeId(), entry.getIndex(), entry.getTerm());

        long prevIndex = entry.getIndex() - 1;
        long prevTerm  = (prevIndex > 0 && raftLog.get(prevIndex) != null)
                ? raftLog.get(prevIndex).getTerm() : 0L;

        AppendEntriesRequest replicaReq = AppendEntriesRequest.newBuilder()
                .setLeaderId(state.getNodeId())
                .setTerm(state.getCurrentTerm())
                .setPrevLogIndex(prevIndex)
                .setPrevLogTerm(prevTerm)
                .addEntries(LogEntryProto.newBuilder()
                        .setTerm(entry.getTerm())
                        .setIndex(entry.getIndex())
                        .setCommand(entry.getCommand())
                        .build())
                .setLeaderCommit(state.getCommitIndex())
                .build();

        int ackCount = 1; // leader self-ack
        for (String peer : peerAddresses) {
            AppendEntriesResponse resp = grpcClient.appendEntries(peer, replicaReq);
            if (resp.getTerm() > state.getCurrentTerm()) {
                state.becomeFollower(resp.getTerm());
                tryMarkFailed(paymentJson);
                return AppendResult.FAILED;
            }
            if (resp.getSuccess()) {
                ackCount++;
            }
        }

        int clusterSize = peerAddresses.size() + 1;
        int majority    = clusterSize / 2 + 1;
        if (ackCount >= majority) {
            state.incrementCommitIndex();
            log.info("Entry index={} committed (acks={}/{})", entry.getIndex(), ackCount, majority);
            persistenceService.commitPayment(paymentJson);
            return AppendResult.COMMITTED;
        }

        log.warn("Entry index={} not committed — insufficient acks ({}/{})",
                entry.getIndex(), ackCount, majority);
        tryMarkFailed(paymentJson);
        return AppendResult.FAILED;
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    private void tryMarkFailed(String paymentJson) {
        try {
            CommittedPaymentRecord record = objectMapper.readValue(paymentJson, CommittedPaymentRecord.class);
            persistenceService.markFailed(record.transactionId());
        } catch (JsonProcessingException e) {
            log.warn("Could not parse transactionId for markFailed: {}", e.getMessage());
        }
    }

    private void startHeartbeats() {
        long intervalMs = raftProperties.getHeartbeatIntervalMs();
        heartbeatScheduler.scheduleAtFixedRate(() -> {
            if (state.getRole() != RaftRole.LEADER) {
                return;
            }
            try {
                AppendEntriesRequest heartbeat = AppendEntriesRequest.newBuilder()
                        .setLeaderId(state.getNodeId())
                        .setTerm(state.getCurrentTerm())
                        .setPrevLogIndex(raftLog.lastIndex())
                        .setPrevLogTerm(raftLog.lastTerm())
                        .setLeaderCommit(state.getCommitIndex())
                        .build(); // empty entries list = heartbeat
                for (String peer : peerAddresses) {
                    AppendEntriesResponse resp = grpcClient.appendEntries(peer, heartbeat);
                    if (resp.getTerm() > state.getCurrentTerm()) {
                        log.info("Node {} stepping down — peer {} has higher term {} (heartbeat)",
                                state.getNodeId(), peer, resp.getTerm());
                        state.becomeFollower(resp.getTerm());
                        return;
                    }
                }
            } catch (Exception e) {
                log.error("Error during heartbeat from {}: {}", state.getNodeId(), e.getMessage(), e);
            }
        }, 0, intervalMs, TimeUnit.MILLISECONDS);
        log.info("Leader {} started heartbeat scheduler (interval={}ms)", state.getNodeId(), intervalMs);
    }

    @PreDestroy
    public void shutdown() {
        heartbeatScheduler.shutdownNow();
        log.info("Heartbeat scheduler shut down for node {}", state.getNodeId());
    }

    // ── Result type ───────────────────────────────────────────────────────────

    public enum AppendResult {
        NOT_LEADER, COMMITTED, FAILED
    }
}
