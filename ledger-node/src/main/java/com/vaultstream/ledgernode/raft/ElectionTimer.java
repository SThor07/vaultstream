package com.vaultstream.ledgernode.raft;

import com.vaultstream.ledgernode.config.RaftProperties;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Component;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Drives RAFT leader-election timeouts.
 *
 * A background task fires every heartbeatIntervalMs. If no heartbeat has been
 * received within the randomised election timeout window, it tells the
 * RaftCoordinator to start a new election.
 *
 * @Lazy on RaftCoordinator breaks the circular dependency:
 *   ElectionTimer → RaftCoordinator → ElectionTimer
 */
@Slf4j
@Component
public class ElectionTimer {

    private final RaftState        raftState;
    private final RaftCoordinator  raftCoordinator;   // injected lazily
    private final RaftProperties   raftProperties;

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "raft-election-timer");
                t.setDaemon(true);
                return t;
            });

    private volatile long lastHeartbeatMs = System.currentTimeMillis();
    private volatile long electionTimeout;

    public ElectionTimer(RaftState raftState,
                         @Lazy RaftCoordinator raftCoordinator,
                         RaftProperties raftProperties) {
        this.raftState       = raftState;
        this.raftCoordinator = raftCoordinator;
        this.raftProperties  = raftProperties;
        this.electionTimeout = randomTimeout();
    }

    @PostConstruct
    public void start() {
        long intervalMs = raftProperties.getHeartbeatIntervalMs();
        scheduler.scheduleAtFixedRate(
                this::checkElectionTimeout,
                intervalMs, intervalMs, TimeUnit.MILLISECONDS
        );
        log.info("Election timer started — node={} interval={}ms initialTimeout={}ms",
                raftState.getNodeId(), intervalMs, electionTimeout);
    }

    /** Called by RaftCoordinator whenever a valid heartbeat arrives. */
    public void resetTimer() {
        lastHeartbeatMs = System.currentTimeMillis();
    }

    @PreDestroy
    public void shutdown() {
        scheduler.shutdownNow();
        log.info("Election timer shut down — node={}", raftState.getNodeId());
    }

    // ── private ──────────────────────────────────────────────────────────────

    private void checkElectionTimeout() {
        try {
            RaftRole role = raftState.getRole();
            if (role == RaftRole.LEADER) {
                return; // leaders send heartbeats, they don't time out
            }
            if (System.currentTimeMillis() - lastHeartbeatMs > electionTimeout) {
                // Re-randomise before starting election to break split-vote loops
                electionTimeout = randomTimeout();
                log.debug("Election timeout fired — node={} role={} newTimeout={}ms",
                        raftState.getNodeId(), role, electionTimeout);
                raftCoordinator.startElection();
            }
        } catch (Exception e) {
            log.error("Unexpected error in election timer — node={}: {}",
                    raftState.getNodeId(), e.getMessage(), e);
        }
    }

    private long randomTimeout() {
        return ThreadLocalRandom.current().nextLong(
                raftProperties.getElectionTimeoutMinMs(),
                (long) raftProperties.getElectionTimeoutMaxMs() + 1
        );
    }
}
