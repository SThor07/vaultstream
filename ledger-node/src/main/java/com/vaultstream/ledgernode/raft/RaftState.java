package com.vaultstream.ledgernode.raft;

import com.vaultstream.ledgernode.config.RaftProperties;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Thread-safe mutable state for a single RAFT node.
 *
 * Compound state transitions (becomeFollower / becomeCandidate / becomeLeader)
 * are synchronized to guarantee that multi-field updates are seen atomically
 * by other threads. Individual atomic reads (getCurrentTerm, getRole…) are
 * lock-free.
 */
@Component
public class RaftState {

    private final AtomicReference<RaftRole> role       = new AtomicReference<>(RaftRole.FOLLOWER);
    private final AtomicLong   currentTerm             = new AtomicLong(0);
    private final AtomicLong   commitIndex             = new AtomicLong(0);
    private final AtomicLong   lastApplied             = new AtomicLong(0);
    private final AtomicInteger votesReceived          = new AtomicInteger(0);

    // volatile: written under the synchronized blocks above, read everywhere
    private volatile String votedFor;
    private volatile String leaderId;

    private final String  nodeId;
    private final RaftLog raftLog;

    public RaftState(RaftProperties properties, RaftLog raftLog) {
        this.nodeId  = properties.getNodeId();
        this.raftLog = raftLog;
    }

    // ── lock-free reads ──────────────────────────────────────────────────────

    public RaftRole getRole()          { return role.get(); }
    public long     getCurrentTerm()   { return currentTerm.get(); }
    public long     getCommitIndex()   { return commitIndex.get(); }
    public long     getLastApplied()   { return lastApplied.get(); }
    public int      getVotesReceived() { return votesReceived.get(); }
    public String   getVotedFor()      { return votedFor; }
    public String   getLeaderId()      { return leaderId; }
    public String   getNodeId()        { return nodeId; }

    public void setLeaderId(String leaderId)  { this.leaderId = leaderId; }
    public void incrementVotesReceived()      { votesReceived.incrementAndGet(); }
    public void incrementCommitIndex()        { commitIndex.incrementAndGet(); }

    /** Persist that we voted for this candidate this term (§5.2). */
    public synchronized void grantVoteTo(String candidateId) {
        votedFor = candidateId;
    }

    /** Advance commitIndex to newIndex if newIndex is greater (atomic, lock-free). */
    public void advanceCommitIndex(long newIndex) {
        commitIndex.updateAndGet(current -> Math.max(current, newIndex));
    }

    // ── synchronized state transitions ───────────────────────────────────────

    /** Revert to follower; higher term resets the per-term vote (§5.1). */
    public synchronized void becomeFollower(long term) {
        role.set(RaftRole.FOLLOWER);
        currentTerm.set(term);
        votedFor = null;
    }

    /** Start a new election: bump term, self-vote, become candidate. */
    public synchronized void becomeCandidate() {
        currentTerm.incrementAndGet();
        role.set(RaftRole.CANDIDATE);
        votesReceived.set(1);
        votedFor = nodeId;
    }

    /** Claim leadership after winning the election. */
    public synchronized void becomeLeader() {
        role.set(RaftRole.LEADER);
        leaderId = nodeId;
    }

    /**
     * RAFT §5.2 + §5.4.1 vote-granting rule.
     *
     * Grant vote iff:
     *   1. candidate's term ≥ our currentTerm
     *   2. we haven't voted this term, or we already voted for this candidate
     *   3. candidate's log is at least as up-to-date as ours
     *      (higher last term wins; equal term → longer log wins)
     */
    public synchronized boolean canVoteFor(String candidateId, long candidateTerm,
                                           long candidateLastLogIndex, long candidateLastLogTerm) {
        if (candidateTerm < currentTerm.get()) {
            return false;
        }
        if (votedFor != null && !votedFor.equals(candidateId)) {
            return false;
        }
        long ourLastTerm  = raftLog.lastTerm();
        long ourLastIndex = raftLog.lastIndex();
        if (candidateLastLogTerm != ourLastTerm) {
            return candidateLastLogTerm > ourLastTerm;
        }
        return candidateLastLogIndex >= ourLastIndex;
    }
}
