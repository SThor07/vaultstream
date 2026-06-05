package com.vaultstream.ledgernode.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "raft")
public class RaftProperties {

    private String nodeId;
    private String peers;
    private int electionTimeoutMinMs;
    private int electionTimeoutMaxMs;
    private int heartbeatIntervalMs;
    private int grpcPort;
}
