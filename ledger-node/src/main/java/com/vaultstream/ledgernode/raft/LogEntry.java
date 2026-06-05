package com.vaultstream.ledgernode.raft;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class LogEntry {

    private long term;
    private long index;
    private String command; // payment JSON payload
}
