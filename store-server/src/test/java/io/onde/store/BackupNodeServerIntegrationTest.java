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
package io.onde.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.store.crypto.KeyManager;
import io.onde.store.health.DiskSpaceGuard;
import io.onde.store.health.NodeHealthState;
import io.onde.store.producer.ProducerContext;
import io.onde.store.replication.ReplicationStreamClient;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.Iterator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.onde.store.internal.BackupNodeServiceImpl;
/**
 * Backup-side operational-guard integration tests (prompt 02.10, deferred from 02.10 ⇒ 02.10c).
 * Mirrors the scenarios from {@code TwoNodeReplicationIntegrationTest} and {@code
 * ThreeNodeClusterIntegrationTest}: real {@link BackupNodeServer} (or, for the disk-full case, a
 * minimally-composed equivalent that injects a forced-BLOCKED {@link DiskSpaceGuard}); real gRPC
 * stream over a localhost port; real {@link ReplicationStreamClient} on the primary side. Verifies
 * that backups honour the same disk / health / metric contract documented in {@code
 * docs/operations.md} (Gap A — backup parity).
 */
class BackupNodeServerIntegrationTest {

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

    /**
     * Compose a primary-only {@link ProducerContext} solely to fabricate a real signed {@link
     * OndeEvent} the test can then stream into the backup. Mirrors the pattern used in {@code
     * MultiBackupReplicationManagerTest.metadataWriteSuccessIsCounted}.
     */
    private static OndeEvent fabricateOneEvent(Path dir, KeyPair kp, byte[] payload)
            throws IOException {
        try (ProducerContext primary =
                ProducerContext.open(dir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, kp)) {
            return primary.writeEvent(payload);
        }
    }

    // -------------------------------------------------------------------------
    // Test 1 — backup with a BLOCKED disk guard refuses replication
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("backup with disk guard BLOCKED refuses replicate with RESOURCE_EXHAUSTED")
    void backupDiskFullRefusesReplication(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();

        // The production BackupNodeServer.start() builds a FileStore-backed disk guard pointed
        // at the temp dir, which is never BLOCKED on a healthy CI host. Compose the same
        // backup-side stack manually using the existing test seam {@link
        // DiskSpaceGuard#createWithUsageSource} so the guard observes a forced "99.95% full"
        // reading and lands in BLOCKED before the first replicate request.
        NodeHealthState nodeHealth = new NodeHealthState();
        ProducerContext follower =
                ProducerContext.open(
                        tmp.resolve("backup"),
                        PRODUCER_ID,
                        SHARD_ID,
                        SEGMENT_SIZE,
                        kp,
                        ProducerContext.DEFAULT_FSYNC_MODE,
                        ProducerContext.DEFAULT_BATCH_SIZE,
                        nodeHealth.asCorruptionListener());
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        DiskSpaceGuard guard =
                DiskSpaceGuard.createWithUsageSource(
                                () -> new DiskSpaceGuard.DiskUsage(1_000_000L, 999_500L),
                                Duration.ofSeconds(30),
                                sched)
                        .start();
        // Sanity: forced-full source produced a BLOCKED guard before any RPC fires.
        assertThat(guard.status()).isEqualTo(DiskSpaceGuard.Status.BLOCKED);

        HybridLogicalClock clock = new HybridLogicalClock();
        BackupNodeServiceImpl service =
                new BackupNodeServiceImpl(
                        follower, clock, "backup-disk-full", null, guard, nodeHealth);
        int port = findFreePort();
        Server grpcServer = NettyServerBuilder.forPort(port).addService(service).build().start();

        try {
            OndeEvent event = fabricateOneEvent(tmp.resolve("primary-tmp"), kp, "p".getBytes());

            ManagedChannel ch = channelTo(port);
            try (ReplicationStreamClient rsc =
                    ReplicationStreamClient.connect(ch, PRODUCER_ID, SHARD_ID)) {
                CompletableFuture<Void> ack = rsc.replicateAndWaitAck(event);
                assertThatThrownBy(() -> ack.get(3, TimeUnit.SECONDS))
                        .as("BLOCKED disk → RESOURCE_EXHAUSTED on the receive side")
                        .isInstanceOf(ExecutionException.class)
                        .hasCauseInstanceOf(StatusRuntimeException.class)
                        .hasMessageContaining("RESOURCE_EXHAUSTED");
            } finally {
                ch.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }

            // The event must NOT have been written to the follower's chain.
            assertThat(walkCount(follower))
                    .as("BLOCKED guard refuses BEFORE storage touch — chain stays empty")
                    .isZero();
        } finally {
            grpcServer.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            try {
                guard.close();
            } catch (RuntimeException ignored) {
                // best-effort
            }
            sched.shutdownNow();
            follower.close();
        }
    }

    // -------------------------------------------------------------------------
    // Test 2 — backup in READ_ONLY refuses replication, local read remains usable
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("backup in READ_ONLY refuses replicate with FAILED_PRECONDITION; reads unaffected")
    void backupCorruptionEntersReadOnly(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        BackupNodeServer backup =
                BackupNodeServer.start(configFor(tmp.resolve("backup"), "backup-readonly", kp, 0));
        try {
            // Replicate one event so the chain has content the local read path can walk
            // afterwards (proves "reads continue in READ_ONLY").
            OndeEvent first = fabricateOneEvent(tmp.resolve("primary-warm"), kp, "warm".getBytes());
            replicateOneEvent(backup.port(), first);
            assertThat(walkCount(backup.follower())).isEqualTo(1L);

            // Drive the backup into READ_ONLY through the same public adapter that
            // OndeSegment's CorruptionListener calls on a CRC mismatch.
            backup.nodeHealth().enterReadOnly("simulated CRC mismatch in test", null);
            assertThat(backup.nodeHealth().current()).isEqualTo(NodeHealthState.Mode.READ_ONLY);

            // A subsequent replicate must fail with FAILED_PRECONDITION.
            OndeEvent second =
                    fabricateOneEvent(tmp.resolve("primary-postcrc"), kp, "post".getBytes());
            ManagedChannel ch = channelTo(backup.port());
            try (ReplicationStreamClient rsc =
                    ReplicationStreamClient.connect(ch, PRODUCER_ID, SHARD_ID)) {
                CompletableFuture<Void> ack = rsc.replicateAndWaitAck(second);
                assertThatThrownBy(() -> ack.get(3, TimeUnit.SECONDS))
                        .as("READ_ONLY → FAILED_PRECONDITION on replicate")
                        .isInstanceOf(ExecutionException.class)
                        .hasCauseInstanceOf(StatusRuntimeException.class)
                        .hasMessageContaining("FAILED_PRECONDITION");
            } finally {
                ch.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }

            // Local read of the previously-replicated chain still works — corruption demoted
            // writes only, not reads (T3 fault model).
            assertThat(walkCount(backup.follower()))
                    .as("READ_ONLY does not block local chain iteration")
                    .isEqualTo(1L);

            // Health-mode gauge reads 1.0 (READ_ONLY).
            Gauge gauge = backup.meterRegistry().find("onde.node.health_mode").gauge();
            assertThat(gauge).as("node-health gauge must be registered").isNotNull();
            assertThat(gauge.value()).isEqualTo(1.0);
        } finally {
            backup.close();
        }
    }

    // -------------------------------------------------------------------------
    // Test 3 — backup exposes the same operational metrics documented for the primary
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("backup MeterRegistry exposes disk + node-health + replication + HLC gauges")
    void backupMetricsParity(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        BackupNodeServer backup =
                BackupNodeServer.start(configFor(tmp.resolve("backup"), "backup-parity", kp, 0));
        try {
            MeterRegistry reg = backup.meterRegistry();

            // 1.1 Storage / disk
            assertGaugeRegistered(reg, "onde.disk.usage_ratio", "backup-parity");
            assertGaugeRegistered(reg, "onde.disk.status", "backup-parity");
            assertGaugeRegistered(reg, "onde.disk.free_bytes", "backup-parity");
            // 1.2 Node health
            assertGaugeRegistered(reg, "onde.node.health_mode", "backup-parity");
            // 1.3 Replication-receive
            assertGaugeRegistered(reg, "onde.replication.hash_mismatch.count", "backup-parity");
            // 1.5 HLC
            assertGaugeRegistered(reg, "onde.hlc.physical_skew_nanos", "backup-parity");
            assertGaugeRegistered(reg, "onde.hlc.backward_jump_count", "backup-parity");

            // Sanity: gauges read sensible defaults at startup (no events yet, no corruption).
            assertThat(reg.find("onde.disk.status").gauge().value())
                    .as("real filesystem on a CI host is below the WARNING threshold")
                    .isLessThan(1.0);
            assertThat(reg.find("onde.node.health_mode").gauge().value()).isEqualTo(0.0);
            assertThat(reg.find("onde.replication.hash_mismatch.count").gauge().value())
                    .isEqualTo(0.0);
        } finally {
            backup.close();
        }
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static void replicateOneEvent(int backupPort, OndeEvent event) throws Exception {
        ManagedChannel ch = channelTo(backupPort);
        try (ReplicationStreamClient rsc =
                ReplicationStreamClient.connect(ch, PRODUCER_ID, SHARD_ID)) {
            rsc.replicateAndWaitAck(event).get(3, TimeUnit.SECONDS);
        } finally {
            ch.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
        }
    }

    private static long walkCount(ProducerContext follower) {
        long n = 0;
        for (Iterator<OndeEvent> it = follower.events(); it.hasNext(); ) {
            it.next();
            n++;
        }
        return n;
    }

    private static void assertGaugeRegistered(MeterRegistry reg, String name, String nodeId) {
        Gauge gauge = reg.find(name).tag("node_id", nodeId).gauge();
        assertThat(gauge)
                .as("gauge %s tagged node_id=%s must be registered", name, nodeId)
                .isNotNull();
    }
}
