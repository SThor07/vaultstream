package com.vaultstream.ledgernode.grpc;

import static com.vaultstream.ledgernode.grpc.RaftProto.AppendEntriesRequest;
import static com.vaultstream.ledgernode.grpc.RaftProto.AppendEntriesResponse;
import static com.vaultstream.ledgernode.grpc.RaftProto.VoteRequest;
import static com.vaultstream.ledgernode.grpc.RaftProto.VoteResponse;

import com.vaultstream.ledgernode.config.RaftProperties;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Manages outbound gRPC channels to every peer in the RAFT cluster.
 *
 * Channels use plaintext (no TLS) suitable for a private cluster network.
 * Each call is bounded to a 200 ms deadline so a slow peer cannot block
 * the election or replication path indefinitely.
 */
@Slf4j
@Component
public class RaftGrpcClient {

    private final List<String>                                         peerAddresses;
    private final Map<String, ManagedChannel>                          channels = new HashMap<>();
    private final Map<String, RaftServiceGrpc.RaftServiceBlockingStub> stubs   = new HashMap<>();

    public RaftGrpcClient(RaftProperties raftProperties) {
        this.peerAddresses = Arrays.stream(raftProperties.getPeers().split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    @PostConstruct
    public void initChannels() {
        for (String peer : peerAddresses) {
            String[] parts = peer.split(":");
            String host = parts[0].trim();
            int    port = Integer.parseInt(parts[1].trim());
            ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port)
                    .usePlaintext()
                    .build();
            channels.put(peer, channel);
            stubs.put(peer, RaftServiceGrpc.newBlockingStub(channel));
            log.info("Initialized gRPC channel → {}", peer);
        }
    }

    // ── RPC wrappers ──────────────────────────────────────────────────────────

    public VoteResponse requestVote(String peerAddress, VoteRequest request) {
        RaftServiceGrpc.RaftServiceBlockingStub stub = stubs.get(peerAddress);
        if (stub == null) {
            log.warn("No gRPC stub for peer {}", peerAddress);
            return VoteResponse.newBuilder().setVoteGranted(false).build();
        }
        try {
            return stub.withDeadlineAfter(200, TimeUnit.MILLISECONDS).requestVote(request);
        } catch (StatusRuntimeException e) {
            log.warn("RequestVote to {} failed: {}", peerAddress, e.getStatus());
            return VoteResponse.newBuilder().setVoteGranted(false).build();
        }
    }

    public AppendEntriesResponse appendEntries(String peerAddress, AppendEntriesRequest request) {
        RaftServiceGrpc.RaftServiceBlockingStub stub = stubs.get(peerAddress);
        if (stub == null) {
            log.warn("No gRPC stub for peer {}", peerAddress);
            return AppendEntriesResponse.newBuilder().setSuccess(false).build();
        }
        try {
            return stub.withDeadlineAfter(200, TimeUnit.MILLISECONDS).appendEntries(request);
        } catch (StatusRuntimeException e) {
            log.warn("AppendEntries to {} failed: {}", peerAddress, e.getStatus());
            return AppendEntriesResponse.newBuilder().setSuccess(false).build();
        }
    }

    @PreDestroy
    public void shutdownChannels() {
        channels.values().forEach(ManagedChannel::shutdown);
        log.info("Shut down {} gRPC client channel(s)", channels.size());
    }
}
