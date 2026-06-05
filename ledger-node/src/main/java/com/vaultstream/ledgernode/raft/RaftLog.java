package com.vaultstream.ledgernode.raft;

import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * In-memory RAFT log. Entries are 1-indexed: index 1 lives at entries.get(0).
 * All methods are synchronized — the log is accessed from both the RaftCoordinator
 * thread and the gRPC handler threads that will be added next.
 */
@Component
public class RaftLog {

    private final List<LogEntry> entries = new ArrayList<>();

    public synchronized void append(LogEntry entry) {
        entries.add(entry);
    }

    /** Returns the entry at the given 1-based index, or null if out of range. */
    public synchronized LogEntry get(long index) {
        int i = (int) index - 1;
        if (i < 0 || i >= entries.size()) {
            return null;
        }
        return entries.get(i);
    }

    /** Returns the 1-based index of the last entry (0 when the log is empty). */
    public synchronized long lastIndex() {
        return entries.size();
    }

    /** Returns the term of the last entry (0 when the log is empty). */
    public synchronized long lastTerm() {
        if (entries.isEmpty()) {
            return 0L;
        }
        return entries.get(entries.size() - 1).getTerm();
    }

    /** Returns a defensive copy of all entries from fromIndex (inclusive, 1-based). */
    public synchronized List<LogEntry> getFrom(long fromIndex) {
        int i = (int) fromIndex - 1;
        if (i < 0 || i >= entries.size()) {
            return Collections.emptyList();
        }
        return new ArrayList<>(entries.subList(i, entries.size()));
    }

    /** Removes all entries from index onwards — used to resolve log conflicts on followers. */
    public synchronized void truncateFrom(long index) {
        int i = (int) index - 1;
        if (i >= 0 && i < entries.size()) {
            entries.subList(i, entries.size()).clear();
        }
    }
}
