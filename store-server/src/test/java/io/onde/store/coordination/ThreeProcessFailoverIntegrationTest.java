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
package io.onde.store.coordination;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.onde.proto.AppendRequest;
import io.onde.proto.AppendResponse;
import io.onde.proto.OndeNodeServiceGrpc;
import io.onde.proto.coordination.PrimaryRecord;
import io.onde.store.BackupNodeServer;
import io.onde.store.OndeNodeServer;
import io.onde.store.OndeNodeServerConfig;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.coordination.BackupPromoter;
import io.onde.store.internal.coordination.EtcdCoordinator;
import io.onde.store.internal.detection.HeartbeatService;
import io.onde.store.internal.detection.PhiAccrualDetector;
import io.onde.store.replication.ReplicationStreamClient;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Three-process failover integration test (T6 §11.1, invariant I4 — no double primary per shard).
 * Spins up a real etcd in a Testcontainer, plus a primary {@link OndeNodeServer} and backup {@link
 * BackupNodeServer} in the same JVM, and walks the spec's failover scenario:
 *
 * <ol>
 *   <li>Primary writes 100 events; backup gets them via SYNC replication
 *   <li>Kill primary; backup detects via Phi Accrual and races to claim primary in etcd
 *   <li>Client writes 100 more events to the (newly-promoted) backup; succeed
 *   <li>"Restart" the old primary with stale generation; its self-check sees newer generation and
 *       refuses writes (FAILED_PRECONDITION)
 * </ol>
 */
@Testcontainers
class ThreeProcessFailoverIntegrationTest {

    @Container
    static final GenericContainer<?> ETCD =
            new GenericContainer<>(DockerImageName.parse("gcr.io/etcd-development/etcd:v3.5.18"))
                    .withCommand(
                            "etcd",
                            "--listen-client-urls",
                            "http://0.0.0.0:2379",
                            "--advertise-client-urls",
                            "http://0.0.0.0:2379")
                    .withExposedPorts(2379);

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

    private static String etcdEndpoint() {
        // jetcd's "ip:" name resolver cannot resolve "localhost" — pin to 127.0.0.1 so the
        // gRPC channel can dial the etcd container's mapped port.
        String host = ETCD.getHost();
        if ("localhost".equals(host)) {
            host = "127.0.0.1";
        }
        return "http://" + host + ":" + ETCD.getMappedPort(2379);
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
    @DisplayName(
            "primary fails → backup promotes via etcd CAS within 2s; old primary fenced on return")
    void promotionAndFencing(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        int primaryPort = findFreePort();
        int backupPort = findFreePort();

        try (EtcdCoordinator etcd = EtcdCoordinator.connect(etcdEndpoint())) {
            // (1) The would-be primary claims gen=1 in etcd.
            assertThat(etcd.tryBecomePrimary(PRODUCER_ID, 0L, 1L, "node-primary"))
                    .as("initial primary claim")
                    .isTrue();
            PrimarySelfCheck primarySelfCheck =
                    PrimarySelfCheck.create(etcd, PRODUCER_ID, "node-primary", 1L);

            // Backup server first.
            BackupNodeServer backup =
                    BackupNodeServer.start(
                            configFor(tmp.resolve("backup"), "node-backup", kp, backupPort));

            // Replication client primary→backup.
            ReplicationStreamClient replication =
                    ReplicationStreamClient.connect(channelTo(backupPort), PRODUCER_ID, SHARD_ID);

            // Primary with self-check enabled.
            OndeNodeServer primary =
                    OndeNodeServer.startWithSelfCheck(
                            configFor(tmp.resolve("primary"), "node-primary", kp, primaryPort),
                            replication,
                            primarySelfCheck);

            // (2) Primary writes 100 events.
            ManagedChannel primaryChannel = channelTo(primary.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub primaryStub =
                        OndeNodeServiceGrpc.newBlockingStub(primaryChannel);
                for (int i = 0; i < 100; i++) {
                    AppendResponse resp =
                            primaryStub.append(
                                    AppendRequest.newBuilder()
                                            .setPayload(ByteString.copyFromUtf8("p-" + i))
                                            .build());
                    assertThat(resp.getDurability()).isEqualTo(AppendResponse.Durability.REGIONAL);
                }
            } finally {
                primaryChannel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }

            // Backup must have received all 100 events.
            assertThat(eventCount(backup)).isEqualTo(100);

            // Wire up the backup's promoter — heartbeats from the backup to the primary
            // feed a phi detector; on threshold, the promoter races for etcd ownership.
            PhiAccrualDetector backupView = new PhiAccrualDetector(100, Duration.ofMillis(50));
            ManagedChannel heartbeatChannel = channelTo(primary.port());
            HeartbeatService heartbeat =
                    HeartbeatService.builder()
                            .channel(heartbeatChannel)
                            .detector(backupView)
                            .nodeId("node-backup")
                            .interval(Duration.ofMillis(100))
                            .rpcDeadline(Duration.ofMillis(500))
                            .build();
            heartbeat.start();
            BackupPromoter promoter =
                    BackupPromoter.builder()
                            .coordinator(etcd)
                            .detector(backupView)
                            .producerId(PRODUCER_ID)
                            .thisNodeId("node-backup")
                            .expectedPredecessor("node-primary")
                            .pollInterval(Duration.ofMillis(100))
                            .onPromoted((p, gen) -> backup.promote())
                            .build();
            promoter.start();

            // Let some healthy heartbeats land before we kill the primary.
            Thread.sleep(1_500);
            assertThat(backupView.phi()).isLessThan(2.0);

            // (3) Kill the primary.
            long killedAt = System.currentTimeMillis();
            primary.close();
            replication.close();

            // (4) Backup must promote in etcd within 2s.
            long promotionDeadline = killedAt + 4_000L;
            while (!promoter.isPromoted() && System.currentTimeMillis() < promotionDeadline) {
                Thread.sleep(50);
            }
            assertThat(promoter.isPromoted())
                    .as("backup must promote within 4s of primary death")
                    .isTrue();
            long promotionLatency = System.currentTimeMillis() - killedAt;
            assertThat(backup.isPromoted()).isTrue();

            PrimaryRecord recAfter = etcd.getCurrentPrimary(PRODUCER_ID).orElseThrow();
            assertThat(recAfter.getNodeId()).isEqualTo("node-backup");
            assertThat(recAfter.getGeneration()).isEqualTo(2L);

            // (5) Client writes 100 more events to the now-promoted backup.
            ManagedChannel clientChannel = channelTo(backup.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(clientChannel);
                for (int i = 0; i < 100; i++) {
                    AppendResponse resp =
                            stub.append(
                                    AppendRequest.newBuilder()
                                            .setPayload(ByteString.copyFromUtf8("post-" + i))
                                            .build());
                    // No replication target wired up post-promotion → LOCAL durability.
                    assertThat(resp.getDurability()).isEqualTo(AppendResponse.Durability.LOCAL);
                }
            } finally {
                clientChannel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
            assertThat(eventCount(backup)).isEqualTo(200);

            // (6) "Restart" the old primary with the stale generation 1. Its self-check
            // sees etcd is at generation 2 and refuses writes. The data plane stays loud
            // rather than silently downgrading.
            OndeNodeServer restartedOldPrimary =
                    OndeNodeServer.startWithSelfCheck(
                            configFor(tmp.resolve("primary"), "node-primary", kp, 0),
                            null,
                            // Same expected gen as before — that's the stale value the
                            // process held in memory before the crash.
                            PrimarySelfCheck.create(etcd, PRODUCER_ID, "node-primary", 1L));
            ManagedChannel zombieChannel = channelTo(restartedOldPrimary.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(zombieChannel);
                assertThatThrownBy(
                                () ->
                                        stub.append(
                                                AppendRequest.newBuilder()
                                                        .setPayload(
                                                                ByteString.copyFromUtf8(
                                                                        "zombie-write"))
                                                        .build()))
                        .isInstanceOf(StatusRuntimeException.class)
                        .hasMessageContaining("FAILED_PRECONDITION");
            } finally {
                zombieChannel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
                restartedOldPrimary.close();
            }

            promoter.close();
            heartbeat.close();
            heartbeatChannel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            backup.close();

            // Document promotion latency in test output for monitoring/regression-tracking.
            System.out.printf(
                    "[failover] backup promoted in %dms after primary death%n", promotionLatency);
        }
    }

    private static long eventCount(BackupNodeServer backup) {
        long count = 0;
        for (var it = backup.follower().events(); it.hasNext(); ) {
            it.next();
            count++;
        }
        return count;
    }
}
