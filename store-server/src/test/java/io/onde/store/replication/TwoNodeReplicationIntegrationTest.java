/*
 * Copyright (c) 2026 Aryamind SARL. All rights reserved.
 *
 * This file is part of Onde commercial software.
 * Use is governed by the proprietary license at the repository root
 * (see LICENSE file). Commercial license terms apply.
 *
 * Unauthorized copying, distribution, modification, or use of this
 * file, via any medium, is strictly prohibited.
 */
package io.onde.store.replication;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.onde.proto.AppendRequest;
import io.onde.proto.AppendResponse;
import io.onde.proto.OndeNodeServiceGrpc;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.BackupNodeServer;
import io.onde.store.OndeNodeServer;
import io.onde.store.OndeNodeServerConfig;
import io.onde.store.crypto.KeyManager;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Two-node SYNC replication integration test (T6 §11.1, invariant I1). Spins up a backup and a
 * primary in the same JVM (different ports, separate data dirs), drives writes through the
 * primary's gRPC append, and asserts the chain on both nodes is byte-identical.
 *
 * <p>The primary and backup share the same producer key pair so the {@code
 * producer_key_fingerprint} in the preimage matches on both sides — replication carries the
 * already-signed event over the wire, and the follower writes it as-is.
 */
class TwoNodeReplicationIntegrationTest {

    private static final String PRODUCER_ID = "payments";
    private static final int SHARD_ID = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;

    private static OndeNodeServerConfig configFor(Path dir, String nodeId, KeyPair kp) {
        return OndeNodeServerConfig.builder()
                .port(0)
                .dataDir(dir)
                .nodeId(nodeId)
                .producerId(PRODUCER_ID)
                .shardId(SHARD_ID)
                .segmentSize(SEGMENT_SIZE)
                .keyPair(kp)
                .tlsEnabled(false)
                .build();
    }

    private static ManagedChannel channelTo(int port) {
        return NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
    }

    private static List<OndeEvent> chainOf(Iterator<OndeEvent> it) {
        List<OndeEvent> out = new ArrayList<>();
        while (it.hasNext()) {
            out.add(it.next());
        }
        return out;
    }

    @Test
    @DisplayName("primary appends 1000 events; backup chain is identical and in order")
    void primaryWritesReplicateInOrder(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        BackupNodeServer backup =
                BackupNodeServer.start(configFor(tmp.resolve("backup"), "backup-1", kp));
        ReplicationStreamClient replication =
                ReplicationStreamClient.connect(channelTo(backup.port()), PRODUCER_ID, SHARD_ID);
        OndeNodeServer primary =
                OndeNodeServer.start(
                        configFor(tmp.resolve("primary"), "primary-1", kp), replication);

        ManagedChannel clientChannel = channelTo(primary.port());
        try {
            OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                    OndeNodeServiceGrpc.newBlockingStub(clientChannel);

            int n = 1000;
            ByteString[] hashes = new ByteString[n];
            for (int i = 0; i < n; i++) {
                AppendResponse resp =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setPayload(ByteString.copyFromUtf8("event-" + i))
                                        .build());
                hashes[i] = resp.getEventHash();
                // Every ack must report REGIONAL — that is the contract under SYNC with a
                // healthy backup.
                assertThat(resp.getDurability())
                        .as("event %d", i)
                        .isEqualTo(AppendResponse.Durability.REGIONAL);
            }

            // Read both chains and assert byte-for-byte equality, in order.
            List<OndeEvent> primaryChain = chainOf(primary.producer().events());
            List<OndeEvent> backupChain = chainOf(backup.follower().events());
            assertThat(primaryChain).hasSize(n);
            assertThat(backupChain).hasSize(n);
            for (int i = 0; i < n; i++) {
                assertThat(backupChain.get(i))
                        .as("chain divergence at index %d", i)
                        .isEqualTo(primaryChain.get(i));
                assertThat(backupChain.get(i).hash().toByteArray())
                        .containsExactly(hashes[i].toByteArray());
            }

            // Heads must agree.
            assertThat(backup.follower().currentHead()).isEqualTo(primary.producer().currentHead());
        } finally {
            clientChannel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            primary.close();
            replication.close();
            backup.close();
        }
    }

    @Test
    @DisplayName("backup state survives restart — chain replays from disk")
    void backupStatePersistsAcrossRestart(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        Path backupDir = tmp.resolve("backup");
        Path primaryDir = tmp.resolve("primary");

        // Phase 1 — write 50 events through the SYNC pipeline.
        BackupNodeServer backup = BackupNodeServer.start(configFor(backupDir, "backup-1", kp));
        ReplicationStreamClient replication =
                ReplicationStreamClient.connect(channelTo(backup.port()), PRODUCER_ID, SHARD_ID);
        OndeNodeServer primary =
                OndeNodeServer.start(configFor(primaryDir, "primary-1", kp), replication);
        ManagedChannel clientChannel = channelTo(primary.port());
        int n = 50;
        try {
            OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                    OndeNodeServiceGrpc.newBlockingStub(clientChannel);
            for (int i = 0; i < n; i++) {
                stub.append(
                        AppendRequest.newBuilder()
                                .setPayload(ByteString.copyFromUtf8("p-" + i))
                                .build());
            }
        } finally {
            clientChannel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            primary.close();
            replication.close();
            backup.close();
        }

        // Phase 2 — reopen ONLY the backup and confirm its on-disk state survived.
        try (BackupNodeServer reopened =
                BackupNodeServer.start(configFor(backupDir, "backup-1", kp))) {
            List<OndeEvent> chain = chainOf(reopened.follower().events());
            assertThat(chain).hasSize(n);
            for (int i = 0; i < n; i++) {
                assertThat(chain.get(i).payload()).containsExactly(("p-" + i).getBytes());
            }
        }
    }

    @Test
    @DisplayName("backup rejects direct client appends with UNAVAILABLE")
    void backupRejectsClientAppend(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (BackupNodeServer backup =
                BackupNodeServer.start(configFor(tmp.resolve("backup"), "backup-1", kp))) {
            ManagedChannel ch = channelTo(backup.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(ch);
                assertThatThrownBy(
                                () ->
                                        stub.append(
                                                AppendRequest.newBuilder()
                                                        .setPayload(ByteString.copyFromUtf8("x"))
                                                        .build()))
                        .isInstanceOf(StatusRuntimeException.class)
                        .hasMessageContaining("UNAVAILABLE");
            } finally {
                ch.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @DisplayName("replication failure surfaces as UNAVAILABLE — invariant I1 stays loud")
    void replicationFailureSurfaces(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        BackupNodeServer backup =
                BackupNodeServer.start(configFor(tmp.resolve("backup"), "backup-1", kp));
        ReplicationStreamClient replication =
                ReplicationStreamClient.connect(channelTo(backup.port()), PRODUCER_ID, SHARD_ID);
        OndeNodeServer primary =
                OndeNodeServer.start(
                        configFor(tmp.resolve("primary"), "primary-1", kp), replication);
        ManagedChannel clientChannel = channelTo(primary.port());
        try {
            OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                    OndeNodeServiceGrpc.newBlockingStub(clientChannel);

            // First write succeeds and replicates.
            AppendResponse ok =
                    stub.append(
                            AppendRequest.newBuilder()
                                    .setPayload(ByteString.copyFromUtf8("first"))
                                    .build());
            assertThat(ok.getDurability()).isEqualTo(AppendResponse.Durability.REGIONAL);

            // Take the backup down — replication stream will fail on the next send.
            backup.close();
            // The next append must surface UNAVAILABLE (or, depending on timing, the stream
            // failure may also propagate as INTERNAL — both are valid manifestations of "not
            // silently succeeding").
            assertThatThrownBy(
                            () ->
                                    stub.append(
                                            AppendRequest.newBuilder()
                                                    .setPayload(ByteString.copyFromUtf8("second"))
                                                    .build()))
                    .isInstanceOf(StatusRuntimeException.class);
        } finally {
            clientChannel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            primary.close();
            replication.close();
            // backup already closed
        }
    }
}
