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
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.onde.proto.AppendRequest;
import io.onde.proto.AppendResponse;
import io.onde.proto.OndeNodeServiceGrpc;
import io.onde.protocol.event.EventHash;
import io.onde.store.BackupNodeServer;
import io.onde.store.OndeNodeServer;
import io.onde.store.OndeNodeServerConfig;
import io.onde.store.cas.CasStore;
import io.onde.store.cas.proto.DegradationMetadata;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.detection.PhiAccrualDetector;
import io.onde.store.internal.detection.ReplicationMetrics;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class GracePeriodIntegrationTest {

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
    @DisplayName("acceptance #1: kill backup, primary phi crosses threshold within ~1 second")
    void phiDetectsBackupFailureWithinOneSecond(@TempDir Path tmp) throws Exception {
        // The acceptance criterion is "primary detects within 1 second". The PhiAccrualDetector
        // unit tests already prove the maths (see PhiAccrualDetectorTest); here we assert that
        // a real heartbeat stream wired to a real backup, then severed, drives phi past the
        // default 8.0 threshold inside ~1.5s of wall-clock latitude (1s + scheduler jitter).
        KeyPair kp = new KeyManager().generateKeyPair();
        int backupPort = findFreePort();
        BackupNodeServer backup =
                BackupNodeServer.start(
                        configFor(tmp.resolve("backup"), "backup-1", kp, backupPort));
        PhiAccrualDetector detector = new PhiAccrualDetector(100, Duration.ofMillis(50));
        try (var heartbeat =
                io.onde.store.internal.detection.HeartbeatService.builder()
                        .channel(channelTo(backupPort))
                        .detector(detector)
                        .nodeId("primary-1")
                        .interval(Duration.ofMillis(100))
                        .rpcDeadline(Duration.ofMillis(500))
                        .build()) {
            heartbeat.start();
            // Let a healthy stream of heartbeats build up the phi window.
            Thread.sleep(2_000);
            assertThat(detector.phi())
                    .as("phi must be small while backup is healthy (was %.2f)", detector.phi())
                    .isLessThan(2.0);

            // Kill the backup.
            backup.close();
            backup = null;

            // Poll until phi crosses threshold or 2 seconds elapse.
            long deadline = System.currentTimeMillis() + 2_000L;
            boolean crossed = false;
            long elapsed = 0;
            long start = System.currentTimeMillis();
            while (System.currentTimeMillis() < deadline) {
                if (detector.phi() > PhiAccrualDetector.DEFAULT_THRESHOLD) {
                    crossed = true;
                    elapsed = System.currentTimeMillis() - start;
                    break;
                }
                Thread.sleep(50);
            }
            assertThat(crossed)
                    .as(
                            "phi crossed default 8.0 threshold within 2s of backup death (final phi=%.2f)",
                            detector.phi())
                    .isTrue();
            // The prompt's acceptance criterion is "within 1 second" — give 1.5s wall-clock
            // latitude since we're polling on a 50ms cadence and the heartbeat scheduler also
            // runs on a 100ms cadence.
            assertThat(elapsed).as("detection latency was %dms", elapsed).isLessThan(1_500L);
        } finally {
            if (backup != null) {
                backup.close();
            }
        }
    }

    @Test
    @DisplayName(
            "acceptance #2: write 50 events during DEGRADED window; restore replays all with restored_at set")
    void degradedEventsReplayWithRestoredAt(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        int backupPort = findFreePort();
        BackupNodeServer backup =
                BackupNodeServer.start(
                        configFor(tmp.resolve("backup"), "backup-1", kp, backupPort));
        OndeNodeServer primary =
                OndeNodeServer.startWithGracePeriod(
                        configFor(tmp.resolve("primary"), "primary-1", kp, 0),
                        producer ->
                                GracePeriodManager.builder()
                                        .cas(producer.cas())
                                        .replicationFactory(
                                                () ->
                                                        ReplicationStreamClient.connect(
                                                                channelTo(backupPort),
                                                                PRODUCER_ID,
                                                                SHARD_ID))
                                        .initialReplication(
                                                ReplicationStreamClient.connect(
                                                        channelTo(backupPort),
                                                        PRODUCER_ID,
                                                        SHARD_ID))
                                        .gracePeriod(Duration.ofSeconds(10))
                                        .replicationTimeout(Duration.ofSeconds(2))
                                        .build());
        GracePeriodManager manager = primary.gracePeriod();

        ManagedChannel clientChannel = channelTo(primary.port());
        try {
            OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                    OndeNodeServiceGrpc.newBlockingStub(clientChannel);

            // Healthy write — must be REGIONAL.
            AppendResponse healthy =
                    stub.append(
                            AppendRequest.newBuilder()
                                    .setPayload(ByteString.copyFromUtf8("healthy"))
                                    .build());
            assertThat(healthy.getDurability()).isEqualTo(AppendResponse.Durability.REGIONAL);

            // Kill the backup — primary will discover on the next replication attempt.
            backup.close();
            backup = null;

            // Write 50 events during the DEGRADED window. All must succeed with DEGRADED
            // durability — the prompt's anti-pattern says: "Don't silently drop events during
            // DEGRADED — they must be tracked and eventually recovered or rejected".
            int n = 50;
            EventHash[] hashes = new EventHash[n];
            for (int i = 0; i < n; i++) {
                AppendResponse resp =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setPayload(ByteString.copyFromUtf8("deg-" + i))
                                        .build());
                assertThat(resp.getDurability())
                        .as("event %d during DEGRADED window", i)
                        .isEqualTo(AppendResponse.Durability.DEGRADED);
                hashes[i] = new EventHash(resp.getEventHash().toByteArray());
            }
            assertThat(manager.state()).isEqualTo(GracePeriodManager.State.DEGRADED);
            assertThat(manager.pendingRecoveryCount()).isGreaterThan(0);

            // Bring the backup back on the same port — manager's reconnect factory will try to
            // open a fresh stream and replay pending events.
            backup =
                    BackupNodeServer.start(
                            configFor(tmp.resolve("backup"), "backup-1", kp, backupPort));

            // Wait for recovery — bounded by the grace period.
            long deadline = System.currentTimeMillis() + 8_000L;
            while (manager.pendingRecoveryCount() > 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(100);
            }
            assertThat(manager.pendingRecoveryCount())
                    .as("all 50 DEGRADED events must drain after backup returns")
                    .isZero();
            // State eventually returns to HEALTHY.
            deadline = System.currentTimeMillis() + 2_000L;
            while (manager.state() != GracePeriodManager.State.HEALTHY
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }
            assertThat(manager.state()).isEqualTo(GracePeriodManager.State.HEALTHY);

            // Use the live CAS store via the producer — opening a second one would deadlock
            // on RocksDB's process-wide lock file.
            CasStore cas = primary.producer().cas();
            for (int i = 0; i < n; i++) {
                final int idx = i;
                DegradationMetadata md =
                        cas.getDegradationEntry(hashes[idx])
                                .orElseThrow(
                                        () ->
                                                new AssertionError(
                                                        "missing degradation entry for event #"
                                                                + idx));
                assertThat(md.getRestoredAt())
                        .as("restored_at for event %d", idx)
                        .isGreaterThan(0L);
                assertThat(md.getDegradationWindowId()).isNotEmpty();
            }
            assertThat(cas.listPendingDegradedEvents()).isEmpty();
        } finally {
            clientChannel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            primary.close();
            if (backup != null) {
                backup.close();
            }
        }
    }

    @Test
    @DisplayName("acceptance #3: backup down past grace period → WriteUnavailableException")
    void writesAreBlockedAfterGracePeriodExpires(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        int backupPort = findFreePort();
        BackupNodeServer backup =
                BackupNodeServer.start(
                        configFor(tmp.resolve("backup"), "backup-1", kp, backupPort));
        OndeNodeServer primary =
                OndeNodeServer.startWithGracePeriod(
                        configFor(tmp.resolve("primary"), "primary-2", kp, 0),
                        producer ->
                                GracePeriodManager.builder()
                                        .cas(producer.cas())
                                        .replicationFactory(
                                                () ->
                                                        ReplicationStreamClient.connect(
                                                                channelTo(backupPort),
                                                                PRODUCER_ID,
                                                                SHARD_ID))
                                        .initialReplication(
                                                ReplicationStreamClient.connect(
                                                        channelTo(backupPort),
                                                        PRODUCER_ID,
                                                        SHARD_ID))
                                        // Short grace so the test isn't slow.
                                        .gracePeriod(Duration.ofSeconds(2))
                                        .replicationTimeout(Duration.ofMillis(500))
                                        .build());
        GracePeriodManager manager = primary.gracePeriod();

        ManagedChannel clientChannel = channelTo(primary.port());
        try {
            OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                    OndeNodeServiceGrpc.newBlockingStub(clientChannel);
            // Warm-up healthy write.
            stub.append(
                    AppendRequest.newBuilder().setPayload(ByteString.copyFromUtf8("ok")).build());

            // Kill backup permanently.
            backup.close();
            backup = null;

            // First post-kill write enters DEGRADED.
            AppendResponse degraded =
                    stub.append(
                            AppendRequest.newBuilder()
                                    .setPayload(ByteString.copyFromUtf8("deg"))
                                    .build());
            assertThat(degraded.getDurability()).isEqualTo(AppendResponse.Durability.DEGRADED);

            // Wait past the grace period (2s) plus a healthy buffer.
            Thread.sleep(3_000);
            assertThat(manager.state()).isEqualTo(GracePeriodManager.State.WRITE_BLOCKED);

            // Subsequent appends MUST fail with UNAVAILABLE — this is the load-bearing
            // assertion for invariant I1: no silent loss past the grace period.
            assertThatThrownBy(
                            () ->
                                    stub.append(
                                            AppendRequest.newBuilder()
                                                    .setPayload(ByteString.copyFromUtf8("blocked"))
                                                    .build()))
                    .isInstanceOf(StatusRuntimeException.class)
                    .hasMessageContaining("UNAVAILABLE");
        } finally {
            clientChannel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            primary.close();
            if (backup != null) {
                backup.close();
            }
        }
    }

    @Test
    @DisplayName(
            "slow backup failure triggers DEGRADED via phi poller (no replication ack timeout needed)")
    void slowBackupFailureTriggersDegravedViaPhiPoller(@TempDir Path tmp) throws Exception {
        // Drive phi up by feeding the detector a controlled clock and letting time advance
        // without recording further heartbeats. The phi poller scheduled inside
        // GracePeriodManager must observe the rising phi and transition the manager into
        // DEGRADED, even though no replication ack ever fails (we never call writeEvent).
        java.util.concurrent.atomic.AtomicLong nowMillis =
                new java.util.concurrent.atomic.AtomicLong(0);
        PhiAccrualDetector detector =
                new PhiAccrualDetector(
                        100,
                        Duration.ofMillis(50),
                        () -> java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(nowMillis.get()));
        // Build a healthy heartbeat window — 100 beats at 100ms intervals.
        for (int i = 0; i < 100; i++) {
            nowMillis.addAndGet(100);
            detector.recordHeartbeat();
        }
        // Phi is small here (well under threshold).
        assertThat(detector.phi()).isLessThan(1.0);

        // Open a CasStore for the manager to use (cf_degradation entries are not used in this
        // test — we are only asserting the state transition).
        try (CasStore cas = new CasStore(tmp.resolve("cas"));
                GracePeriodManager manager =
                        GracePeriodManager.builder()
                                .cas(cas)
                                .detector(detector)
                                // No replication factory — the test deliberately does not
                                // exercise writeEvent / replication; it asserts the poller
                                // alone can drive DEGRADED.
                                .gracePeriod(Duration.ofMinutes(5))
                                .phiPollInterval(Duration.ofMillis(50))
                                .phiThreshold(8.0)
                                .build()) {
            assertThat(manager.state()).isEqualTo(GracePeriodManager.State.HEALTHY);

            // Simulate a slow backup failure: time advances 2 seconds without any new
            // heartbeat being recorded. Phi rises far past the 8.0 threshold.
            nowMillis.addAndGet(2_000);
            assertThat(detector.phi())
                    .as("phi must exceed threshold once 2s of silence has passed")
                    .isGreaterThan(8.0);

            // Wait for the poller (50ms cadence) to observe and trip DEGRADED.
            long deadline = System.currentTimeMillis() + 1_500L;
            while (manager.state() == GracePeriodManager.State.HEALTHY
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(25);
            }
            assertThat(manager.state())
                    .as(
                            "phi poller must drive HEALTHY → DEGRADED on slow failure"
                                    + " (final phi=%.2f)",
                            detector.phi())
                    .isEqualTo(GracePeriodManager.State.DEGRADED);
            assertThat(manager.currentWindowId())
                    .as("a fresh degradation window must be opened on transition")
                    .isNotEmpty();
        }
    }

    @Test
    @DisplayName("phi gauge is registered on the meter registry")
    void phiGaugeRegistered() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        PhiAccrualDetector detector = new PhiAccrualDetector();
        ReplicationMetrics.register(registry, "node-test", detector, null);

        Gauge gauge = registry.find("onde.replication.phi").tag("node_id", "node-test").gauge();
        assertThat(gauge).as("onde.replication.phi gauge must be registered").isNotNull();
        // Initial value is 0 (no heartbeats yet).
        assertThat(gauge.value()).isZero();

        // After a heartbeat the value updates on demand.
        detector.recordHeartbeat();
        assertThat(gauge.value()).isGreaterThanOrEqualTo(0.0);
    }
}
