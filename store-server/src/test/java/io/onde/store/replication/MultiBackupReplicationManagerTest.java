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
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.onde.proto.AppendRequest;
import io.onde.proto.AppendResponse;
import io.onde.proto.OndeNodeServiceGrpc;
import io.onde.store.BackupNodeServer;
import io.onde.store.OndeNodeServer;
import io.onde.store.OndeNodeServerConfig;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.replication.MultiBackupReplicationManager;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Unit-ish coverage of {@link MultiBackupReplicationManager} composition rules — invariants I-3N-1
 * (REGIONAL = all backups ack) and I-3N-2 (each backup an independent GPM). Uses real {@link
 * BackupNodeServer} processes on loopback rather than mocking the replication stream; etcd is not
 * involved.
 */
class MultiBackupReplicationManagerTest {

    private static final String PRODUCER_ID = "payments";
    private static final int SHARD_ID = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;

    private static OndeNodeServerConfig configFor(Path dir, String nodeId, KeyPair kp, int port) {
        return OndeNodeServerConfig.builder()
                .port(port)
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

    private static int findFreePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    @Test
    @DisplayName("two healthy backups → REGIONAL on each ack (invariant I-3N-1)")
    void twoHealthyBackupsAckEveryWrite(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        int p2 = findFreePort();
        int p3 = findFreePort();
        BackupNodeServer node2 =
                BackupNodeServer.start(configFor(tmp.resolve("node-2"), "node-2", kp, p2));
        BackupNodeServer node3 =
                BackupNodeServer.start(configFor(tmp.resolve("node-3"), "node-3", kp, p3));
        OndeNodeServer primary =
                OndeNodeServer.startWithMultiBackup(
                        configFor(tmp.resolve("node-1"), "node-1", kp, 0),
                        producer ->
                                MultiBackupReplicationManager.builder()
                                        .cas(producer.cas())
                                        .producerId(PRODUCER_ID)
                                        .shardId(SHARD_ID)
                                        .gracePeriod(Duration.ofSeconds(2))
                                        .replicationTimeout(Duration.ofMillis(500))
                                        .build());
        // Test access: addBackup is on the internal concrete class;
        // production callers use MultiBackupStatus (the narrowed public interface).
        ((MultiBackupReplicationManager) primary.multiBackup())
                .addBackup("node-2", "127.0.0.1:" + p2);
        // Test access: addBackup is on the internal concrete class;
        // production callers use MultiBackupStatus (the narrowed public interface).
        ((MultiBackupReplicationManager) primary.multiBackup())
                .addBackup("node-3", "127.0.0.1:" + p3);

        ManagedChannel client = channelTo(primary.port());
        try {
            OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                    OndeNodeServiceGrpc.newBlockingStub(client);
            for (int i = 0; i < 20; i++) {
                AppendResponse resp =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setPayload(ByteString.copyFromUtf8("e-" + i))
                                        .build());
                assertThat(resp.getDurability())
                        .as("event %d must be REGIONAL — both backups acked", i)
                        .isEqualTo(AppendResponse.Durability.REGIONAL);
            }
            assertThat(primary.multiBackup().healthyBackupCount()).isEqualTo(2);
            assertThat(primary.multiBackup().activeBackupCount()).isEqualTo(2);
        } finally {
            client.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            primary.close();
            node2.close();
            node3.close();
        }
    }

    @Test
    @DisplayName("kill one of two backups → cluster reports DEGRADED (not WRITE_BLOCKED)")
    void singleBackupFailureProducesDegraded(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        int p2 = findFreePort();
        int p3 = findFreePort();
        BackupNodeServer node2 =
                BackupNodeServer.start(configFor(tmp.resolve("node-2"), "node-2", kp, p2));
        BackupNodeServer node3 =
                BackupNodeServer.start(configFor(tmp.resolve("node-3"), "node-3", kp, p3));
        OndeNodeServer primary =
                OndeNodeServer.startWithMultiBackup(
                        configFor(tmp.resolve("node-1"), "node-1", kp, 0),
                        producer ->
                                MultiBackupReplicationManager.builder()
                                        .cas(producer.cas())
                                        .producerId(PRODUCER_ID)
                                        .shardId(SHARD_ID)
                                        .gracePeriod(Duration.ofSeconds(5))
                                        .replicationTimeout(Duration.ofMillis(500))
                                        .build());
        // Test access: addBackup is on the internal concrete class;
        // production callers use MultiBackupStatus (the narrowed public interface).
        ((MultiBackupReplicationManager) primary.multiBackup())
                .addBackup("node-2", "127.0.0.1:" + p2);
        // Test access: addBackup is on the internal concrete class;
        // production callers use MultiBackupStatus (the narrowed public interface).
        ((MultiBackupReplicationManager) primary.multiBackup())
                .addBackup("node-3", "127.0.0.1:" + p3);

        ManagedChannel client = channelTo(primary.port());
        try {
            OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                    OndeNodeServiceGrpc.newBlockingStub(client);
            stub.append(
                    AppendRequest.newBuilder()
                            .setPayload(ByteString.copyFromUtf8("warm-up"))
                            .build());

            // Kill node-2; node-3 still healthy.
            node2.close();
            node2 = null;

            // First post-kill write times out for node-2 and trips its GPM into DEGRADED;
            // node-3 still acks, so the composite durability is DEGRADED.
            AppendResponse degraded =
                    stub.append(
                            AppendRequest.newBuilder()
                                    .setPayload(ByteString.copyFromUtf8("after-kill"))
                                    .build());
            assertThat(degraded.getDurability()).isEqualTo(AppendResponse.Durability.DEGRADED);
            assertThat(primary.multiBackup().healthyBackupCount()).isEqualTo(1);
            assertThat(primary.multiBackup().activeBackupCount()).isEqualTo(2);
        } finally {
            client.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            primary.close();
            if (node2 != null) {
                node2.close();
            }
            node3.close();
        }
    }

    @Test
    @DisplayName(
            "kill both backups; after grace period writes throw UNAVAILABLE (cluster WRITE_BLOCKED)")
    void allBackupsBlockedThrowsUnavailable(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        int p2 = findFreePort();
        int p3 = findFreePort();
        BackupNodeServer node2 =
                BackupNodeServer.start(configFor(tmp.resolve("node-2"), "node-2", kp, p2));
        BackupNodeServer node3 =
                BackupNodeServer.start(configFor(tmp.resolve("node-3"), "node-3", kp, p3));
        // Short grace so the test runs in seconds not minutes.
        OndeNodeServer primary =
                OndeNodeServer.startWithMultiBackup(
                        configFor(tmp.resolve("node-1"), "node-1", kp, 0),
                        producer ->
                                MultiBackupReplicationManager.builder()
                                        .cas(producer.cas())
                                        .producerId(PRODUCER_ID)
                                        .shardId(SHARD_ID)
                                        .gracePeriod(Duration.ofSeconds(2))
                                        .replicationTimeout(Duration.ofMillis(300))
                                        .build());
        // Test access: addBackup is on the internal concrete class;
        // production callers use MultiBackupStatus (the narrowed public interface).
        ((MultiBackupReplicationManager) primary.multiBackup())
                .addBackup("node-2", "127.0.0.1:" + p2);
        // Test access: addBackup is on the internal concrete class;
        // production callers use MultiBackupStatus (the narrowed public interface).
        ((MultiBackupReplicationManager) primary.multiBackup())
                .addBackup("node-3", "127.0.0.1:" + p3);

        ManagedChannel client = channelTo(primary.port());
        try {
            OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                    OndeNodeServiceGrpc.newBlockingStub(client);
            stub.append(
                    AppendRequest.newBuilder()
                            .setPayload(ByteString.copyFromUtf8("warm-up"))
                            .build());

            node2.close();
            node3.close();
            node2 = null;
            node3 = null;

            // First write after both die: both backups will time out and transition to
            // DEGRADED. Cluster reports DEGRADED for now.
            AppendResponse first =
                    stub.append(
                            AppendRequest.newBuilder()
                                    .setPayload(ByteString.copyFromUtf8("d-1"))
                                    .build());
            assertThat(first.getDurability()).isEqualTo(AppendResponse.Durability.DEGRADED);

            // Wait past the grace period (2s) plus jitter — both per-backup GPMs flip into
            // WRITE_BLOCKED, and the cluster therefore refuses subsequent writes.
            Thread.sleep(3_000);

            assertThatThrownBy(
                            () ->
                                    stub.append(
                                            AppendRequest.newBuilder()
                                                    .setPayload(ByteString.copyFromUtf8("blocked"))
                                                    .build()))
                    .isInstanceOf(io.grpc.StatusRuntimeException.class)
                    .hasMessageContaining("UNAVAILABLE");
            assertThat(primary.multiBackup().healthyBackupCount()).isZero();
        } finally {
            client.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            primary.close();
            if (node2 != null) {
                node2.close();
            }
            if (node3 != null) {
                node3.close();
            }
        }
    }

    @Test
    @DisplayName("metadata write success increments success counter")
    void metadataWriteSuccessIsCounted(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        int p2 = findFreePort();
        BackupNodeServer node2 =
                BackupNodeServer.start(configFor(tmp.resolve("node-2"), "node-2", kp, p2));
        try (var producer =
                io.onde.store.producer.ProducerContext.open(
                        tmp.resolve("node-1"), PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, kp)) {
            io.onde.store.coordination.InMemoryCoordinationStore coord =
                    new io.onde.store.coordination.InMemoryCoordinationStore();
            coord.compareAndSwapActiveSet(
                    PRODUCER_ID,
                    0L,
                    new io.onde.store.internal.coordination.ActiveSet(
                            1L, "node-1", java.util.List.of("node-2"), 2));
            io.onde.store.internal.coordination.ActiveSetManager mgr =
                    io.onde.store.internal.coordination.ActiveSetManager.open(coord, PRODUCER_ID);
            try (MultiBackupReplicationManager mbrm =
                    MultiBackupReplicationManager.builder()
                            .cas(producer.cas())
                            .producerId(PRODUCER_ID)
                            .shardId(SHARD_ID)
                            .activeSetManager(mgr)
                            .gracePeriod(Duration.ofSeconds(2))
                            .replicationTimeout(Duration.ofMillis(500))
                            .build()) {
                mbrm.addBackup("node-2", "127.0.0.1:" + p2);

                io.onde.protocol.event.OndeEvent event = producer.writeEvent("payload".getBytes());
                io.onde.proto.AppendResponse.Durability d = mbrm.replicateToAll(event);

                assertThat(d).isEqualTo(io.onde.proto.AppendResponse.Durability.REGIONAL);
                assertThat(mbrm.metadataWriteSuccessCount())
                        .as("happy path increments the success counter")
                        .isEqualTo(1L);
                assertThat(mbrm.metadataWriteFailureCount()).isZero();
                assertThat(producer.cas().getActiveSetMetadata(event.hash()))
                        .as("metadata persisted")
                        .isPresent();
            }
        } finally {
            node2.close();
        }
    }

    @Test
    @DisplayName(
            "metadata write failure increments failure counter and surfaces, write still commits")
    void metadataWriteFailureIsObservable(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        int p2 = findFreePort();
        BackupNodeServer node2 =
                BackupNodeServer.start(configFor(tmp.resolve("node-2"), "node-2", kp, p2));
        try (var producer =
                io.onde.store.producer.ProducerContext.open(
                        tmp.resolve("node-1"), PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, kp)) {
            // Subclass CasStore so putActiveSetMetadata throws while everything else delegates.
            // Pointed at a SEPARATE RocksDB dir so it doesn't conflict with the producer's
            // cas (the producer writes events and head pointers there; this throwing cas only
            // serves MBRM's metadata write).
            io.onde.store.cas.CasStore throwingCas =
                    new io.onde.store.cas.CasStore(tmp.resolve("throwing-cas")) {
                        @Override
                        public void putActiveSetMetadata(
                                io.onde.protocol.event.EventHash eventHash,
                                io.onde.store.cas.proto.ActiveSetMetadata metadata) {
                            throw new RuntimeException("simulated metadata write failure");
                        }
                    };
            try {
                io.onde.store.coordination.InMemoryCoordinationStore coord =
                        new io.onde.store.coordination.InMemoryCoordinationStore();
                coord.compareAndSwapActiveSet(
                        PRODUCER_ID,
                        0L,
                        new io.onde.store.internal.coordination.ActiveSet(
                                1L, "node-1", java.util.List.of("node-2"), 2));
                io.onde.store.internal.coordination.ActiveSetManager mgr =
                        io.onde.store.internal.coordination.ActiveSetManager.open(
                                coord, PRODUCER_ID);

                try (MultiBackupReplicationManager mbrm =
                        MultiBackupReplicationManager.builder()
                                .cas(throwingCas)
                                .producerId(PRODUCER_ID)
                                .shardId(SHARD_ID)
                                .activeSetManager(mgr)
                                .gracePeriod(Duration.ofSeconds(2))
                                .replicationTimeout(Duration.ofMillis(500))
                                .build()) {
                    mbrm.addBackup("node-2", "127.0.0.1:" + p2);

                    io.onde.protocol.event.OndeEvent event =
                            producer.writeEvent("payload".getBytes());

                    // The replicate-to-all call must NOT throw. Provenance failure is observable
                    // via metric, but the event is durable on segment + replicated to backup.
                    io.onde.proto.AppendResponse.Durability d = mbrm.replicateToAll(event);

                    assertThat(d).isEqualTo(io.onde.proto.AppendResponse.Durability.REGIONAL);
                    assertThat(mbrm.metadataWriteFailureCount())
                            .as("failure counter incremented")
                            .isEqualTo(1L);
                    assertThat(mbrm.metadataWriteSuccessCount()).isZero();

                    // Chain still verifies — provenance gap does not break I2 (no chain break
                    // after ack). The producer's chain has the event and its hash links.
                    long n = 0;
                    for (var it = producer.events(); it.hasNext(); ) {
                        it.next();
                        n++;
                    }
                    assertThat(n).isEqualTo(1L);
                }
            } finally {
                throwingCas.close();
            }
        } finally {
            node2.close();
        }
    }

    @Test
    @DisplayName("zero backups configured → first write throws UNAVAILABLE (no quorum trick)")
    void zeroBackupsRefusesWrites(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        OndeNodeServer primary =
                OndeNodeServer.startWithMultiBackup(
                        configFor(tmp.resolve("node-1"), "node-1", kp, 0),
                        producer ->
                                MultiBackupReplicationManager.builder()
                                        .cas(producer.cas())
                                        .producerId(PRODUCER_ID)
                                        .shardId(SHARD_ID)
                                        .build());

        ManagedChannel client = channelTo(primary.port());
        try {
            OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                    OndeNodeServiceGrpc.newBlockingStub(client);
            assertThatThrownBy(
                            () ->
                                    stub.append(
                                            AppendRequest.newBuilder()
                                                    .setPayload(ByteString.copyFromUtf8("x"))
                                                    .build()))
                    .isInstanceOf(io.grpc.StatusRuntimeException.class)
                    .hasMessageContaining("UNAVAILABLE");
        } finally {
            client.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            primary.close();
        }
    }
}
