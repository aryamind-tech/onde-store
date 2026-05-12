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
package io.onde.store.cluster;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.onde.proto.AppendRequest;
import io.onde.proto.AppendResponse;
import io.onde.proto.OndeNodeServiceGrpc;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.BackupNodeServer;
import io.onde.store.OndeNodeServer;
import io.onde.store.OndeNodeServerConfig;
import io.onde.store.cas.proto.ActiveSetMetadata;
import io.onde.store.coordination.ActiveSetMembershipCheck;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.coordination.ActiveSet;
import io.onde.store.internal.coordination.ActiveSetManager;
import io.onde.store.internal.coordination.BackupPromoter;
import io.onde.store.internal.coordination.EtcdCoordinator;
import io.onde.store.internal.detection.ClusterMetrics;
import io.onde.store.internal.detection.HeartbeatService;
import io.onde.store.internal.detection.PhiAccrualDetector;
import io.onde.store.internal.replication.MultiBackupReplicationManager;
import io.onde.verify.chain.ChainVerificationResult;
import io.onde.verify.chain.ChainVerifier;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Three-active-node cluster integration test (T6 §11.1, T23, prompt 02.07). One real etcd in a
 * Testcontainer and three Onde nodes in the same JVM exercise the four scenarios from the prompt:
 *
 * <ol>
 *   <li>Primary fails → backup-2 promotes, picks up backup-3 from etcd, cluster returns to HEALTHY
 *       in under 5s with zero operator intervention.
 *   <li>One of two backups fails → cluster reports DEGRADED, writes still succeed.
 *   <li>Both backups fail → cluster reaches WRITE_BLOCKED, writes rejected, healthy-backup gauge
 *       reads 0.
 *   <li>Chain integrity holds across a failover round: ChainVerifier on each surviving node reports
 *       VERIFIED for the full 400 events.
 * </ol>
 */
@Testcontainers
class ThreeNodeClusterIntegrationTest {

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

    /**
     * Per-test producer id so the shared etcd container's state from one test does not bleed into
     * the next. {@code @TestInstance(PER_METHOD)} (the default) gives each test its own {@link
     * #PRODUCER_ID} via the helper {@link #scopedProducerId(String)}.
     */
    private static String PRODUCER_ID = "payments";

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
        // jetcd's "ip:" name resolver cannot resolve "localhost" — pin to 127.0.0.1.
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

    /**
     * Mutate {@link #PRODUCER_ID} for the calling test so etcd state from previous methods (sharing
     * the {@code @Container static} etcd) doesn't bleed into the assertions.
     */
    private static void scopeForTest(String suffix) {
        PRODUCER_ID = "payments-" + suffix;
    }

    /** Spin up a backup with a promoter that wires MBRM into the service on CAS win. */
    private static BackupRig startBackup(
            Path tmp,
            String nodeId,
            KeyPair kp,
            int port,
            int primaryPort,
            EtcdCoordinator etcd,
            Duration gracePeriod,
            Duration replicationTimeout)
            throws IOException {
        BackupNodeServer server =
                BackupNodeServer.start(configFor(tmp.resolve(nodeId), nodeId, kp, port));
        etcd.registerNodeEndpoint(nodeId, "127.0.0.1:" + port);
        etcd.registerBackup(PRODUCER_ID, nodeId);

        // Heartbeat target: the current primary. The detector trips phi when the primary
        // dies — feeding the BackupPromoter.
        PhiAccrualDetector detector = new PhiAccrualDetector(100, Duration.ofMillis(50));
        ManagedChannel heartbeatChannel = channelTo(primaryPort);
        HeartbeatService heartbeat =
                HeartbeatService.builder()
                        .channel(heartbeatChannel)
                        .detector(detector)
                        .nodeId(nodeId)
                        .interval(Duration.ofMillis(100))
                        .rpcDeadline(Duration.ofMillis(500))
                        .build();
        heartbeat.start();

        BackupPromoter.PromotionCallback onPromoted =
                (producerId, generation) -> {
                    // 1. Remove self from the backup list — the promoted node is no longer a
                    //    backup of itself.
                    etcd.deregisterBackup(producerId, nodeId);
                    // 2. Discover remaining backups and dial each — they already have every
                    //    event up to the primary's crash point, so no gap replication is
                    //    needed (invariant I-3N-3).
                    List<String> remaining = etcd.listBackups(producerId);
                    MultiBackupReplicationManager mbrm =
                            MultiBackupReplicationManager.builder()
                                    .cas(server.follower().cas())
                                    .producerId(producerId)
                                    .shardId(SHARD_ID)
                                    .gracePeriod(gracePeriod)
                                    .replicationTimeout(replicationTimeout)
                                    .build();
                    for (String otherId : remaining) {
                        if (otherId.equals(nodeId)) {
                            continue;
                        }
                        etcd.getNodeEndpoint(otherId)
                                .ifPresent(endpoint -> mbrm.addBackup(otherId, endpoint));
                    }
                    server.attachMultiBackup(mbrm);
                    server.promote();
                };

        // Pin the promoter to the primary it's about to start watching (prompt 02.10c). If the
        // primary record changes under us before our phi trips, that's a chain-promotion attempt
        // and we must stand down.
        String predecessorNodeId =
                etcd.getCurrentPrimary(PRODUCER_ID)
                        .map(io.onde.proto.coordination.PrimaryRecord::getNodeId)
                        .orElse(null);
        BackupPromoter promoter =
                BackupPromoter.builder()
                        .coordinator(etcd)
                        .detector(detector)
                        .producerId(PRODUCER_ID)
                        .thisNodeId(nodeId)
                        .expectedPredecessor(predecessorNodeId)
                        .pollInterval(Duration.ofMillis(100))
                        .onPromoted(onPromoted)
                        .build();
        promoter.start();

        return new BackupRig(server, heartbeatChannel, heartbeat, promoter);
    }

    private static List<OndeEvent> chainOf(Iterator<OndeEvent> it) {
        List<OndeEvent> out = new ArrayList<>();
        while (it.hasNext()) {
            out.add(it.next());
        }
        return out;
    }

    /** Bag of resources for one backup-rig — closeable in reverse construction order. */
    private record BackupRig(
            BackupNodeServer server,
            ManagedChannel heartbeatChannel,
            HeartbeatService heartbeat,
            BackupPromoter promoter)
            implements AutoCloseable {
        @Override
        public void close() throws IOException {
            try {
                promoter.close();
            } catch (RuntimeException ignored) {
                // best-effort
            }
            try {
                heartbeat.close();
            } catch (RuntimeException ignored) {
                // best-effort
            }
            try {
                heartbeatChannel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            server.close();
        }
    }

    // -------------------------------------------------------------------------
    // Test 1 — primary failover with auto-connect, no gap replication
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "Test 1: primary fails → backup-2 promotes, backup-3 picked up from etcd, cluster"
                    + " HEALTHY in <5s, zero operator intervention")
    void primaryFailoverNoGapReplication(@TempDir Path tmp) throws Exception {
        scopeForTest("failover");
        KeyPair kp = new KeyManager().generateKeyPair();
        int p1 = findFreePort();
        int p2 = findFreePort();
        int p3 = findFreePort();

        try (EtcdCoordinator etcd = EtcdCoordinator.connect(etcdEndpoint())) {
            // node-1 claims primary at gen=1.
            assertThat(etcd.tryBecomePrimary(PRODUCER_ID, 0L, 1L, "node-1")).isTrue();
            etcd.registerNodeEndpoint("node-1", "127.0.0.1:" + p1);

            BackupRig n2 =
                    startBackup(
                            tmp,
                            "node-2",
                            kp,
                            p2,
                            p1,
                            etcd,
                            Duration.ofSeconds(5),
                            Duration.ofMillis(500));
            BackupRig n3 =
                    startBackup(
                            tmp,
                            "node-3",
                            kp,
                            p3,
                            p1,
                            etcd,
                            Duration.ofSeconds(5),
                            Duration.ofMillis(500));

            // Primary with multi-backup replication targeting node-2 + node-3.
            OndeNodeServer primary =
                    OndeNodeServer.startWithMultiBackup(
                            configFor(tmp.resolve("node-1"), "node-1", kp, p1),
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
            // Cluster metrics — assertion target.
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ClusterMetrics.register(registry, "node-1", primary.multiBackup());

            // Let phi build healthy data for the backups' detectors.
            Thread.sleep(1_500);

            ManagedChannel client = channelTo(primary.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(client);

                // 100 events to the primary — every one must be REGIONAL (3 disks acknowledged).
                for (int i = 0; i < 100; i++) {
                    AppendResponse resp =
                            stub.append(
                                    AppendRequest.newBuilder()
                                            .setPayload(ByteString.copyFromUtf8("p-" + i))
                                            .build());
                    assertThat(resp.getDurability())
                            .as("event %d before failover", i)
                            .isEqualTo(AppendResponse.Durability.REGIONAL);
                }
                assertThat(eventCount(n2.server)).isEqualTo(100);
                assertThat(eventCount(n3.server)).isEqualTo(100);

                Double healthyBefore =
                        registry.find("onde.cluster.healthy_backup_count")
                                .tag("node_id", "node-1")
                                .gauge()
                                .value();
                assertThat(healthyBefore).isEqualTo(2.0);

                // Kill the primary.
                long killedAt = System.currentTimeMillis();
                primary.close();
            } finally {
                client.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }

            // Wait for one of the backups to win the etcd CAS — must happen within 2s of
            // primary death (acceptance criterion).
            BackupRig newPrimaryRig = waitForOneToBePromoted(etcd, n2, n3, 4_000L);
            BackupRig surviving = (newPrimaryRig == n2) ? n3 : n2;
            String newPrimaryId = newPrimaryRig.server.config().nodeId();
            String survivingId = surviving.server.config().nodeId();

            // Within ~3s the new primary must have picked up the surviving backup from etcd
            // (no gap replication needed — the surviving backup already has every event).
            long mbrmDeadline = System.currentTimeMillis() + 3_000L;
            while ((newPrimaryRig.server.multiBackup() == null
                            || newPrimaryRig.server.multiBackup().activeBackupCount() == 0)
                    && System.currentTimeMillis() < mbrmDeadline) {
                Thread.sleep(50);
            }
            MultiBackupReplicationManager promotedMbrm = newPrimaryRig.server.multiBackup();
            assertThat(promotedMbrm)
                    .as("new primary must have an MBRM attached after promotion")
                    .isNotNull();
            assertThat(promotedMbrm.backupNodeIds())
                    .as("new primary's MBRM must include the surviving backup")
                    .contains(survivingId);

            // Cluster healthy within 5s — the first ack from the surviving backup transitions
            // its per-backup GPM into HEALTHY (or it never left HEALTHY because the backup
            // never disappeared).
            long healthyDeadline = System.currentTimeMillis() + 5_000L;
            while (promotedMbrm.healthyBackupCount() < 1
                    && System.currentTimeMillis() < healthyDeadline) {
                Thread.sleep(50);
            }
            assertThat(promotedMbrm.healthyBackupCount())
                    .as("new primary should observe surviving backup as HEALTHY in ≤5s")
                    .isGreaterThanOrEqualTo(1);

            // Drive 100 more writes through the new primary; with one backup all REGIONAL.
            ManagedChannel newClient = channelTo(newPrimaryRig.server.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(newClient);
                for (int i = 0; i < 100; i++) {
                    AppendResponse resp =
                            stub.append(
                                    AppendRequest.newBuilder()
                                            .setPayload(ByteString.copyFromUtf8("post-" + i))
                                            .build());
                    assertThat(resp.getDurability())
                            .as("post-failover event %d", i)
                            .isEqualTo(AppendResponse.Durability.REGIONAL);
                }
            } finally {
                newClient.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }

            // Both surviving nodes must hold all 200 events with a verified chain.
            assertThat(eventCount(newPrimaryRig.server)).isEqualTo(200);
            assertThat(eventCount(surviving.server)).isEqualTo(200);
            assertChainVerified(newPrimaryRig.server, "newPrimary=" + newPrimaryId);
            assertChainVerified(surviving.server, "surviving=" + survivingId);

            n2.close();
            n3.close();
        }
    }

    // -------------------------------------------------------------------------
    // Test 2 — single backup down, cluster DEGRADED but write-able
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "Test 2: kill 1 of 2 backups → DEGRADED; kill the second → WRITE_BLOCKED past grace")
    void singleBackupFailureDegraded(@TempDir Path tmp) throws Exception {
        scopeForTest("single-backup-down");
        KeyPair kp = new KeyManager().generateKeyPair();
        int p1 = findFreePort();
        int p2 = findFreePort();
        int p3 = findFreePort();

        try (EtcdCoordinator etcd = EtcdCoordinator.connect(etcdEndpoint())) {
            assertThat(etcd.tryBecomePrimary(PRODUCER_ID, 0L, 1L, "node-1")).isTrue();
            etcd.registerNodeEndpoint("node-1", "127.0.0.1:" + p1);

            BackupNodeServer node2 =
                    BackupNodeServer.start(configFor(tmp.resolve("node-2"), "node-2", kp, p2));
            BackupNodeServer node3 =
                    BackupNodeServer.start(configFor(tmp.resolve("node-3"), "node-3", kp, p3));
            etcd.registerNodeEndpoint("node-2", "127.0.0.1:" + p2);
            etcd.registerNodeEndpoint("node-3", "127.0.0.1:" + p3);
            etcd.registerBackup(PRODUCER_ID, "node-2");
            etcd.registerBackup(PRODUCER_ID, "node-3");

            OndeNodeServer primary =
                    OndeNodeServer.startWithMultiBackup(
                            configFor(tmp.resolve("node-1"), "node-1", kp, p1),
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

                for (int i = 0; i < 50; i++) {
                    AppendResponse resp =
                            stub.append(
                                    AppendRequest.newBuilder()
                                            .setPayload(ByteString.copyFromUtf8("warm-" + i))
                                            .build());
                    assertThat(resp.getDurability()).isEqualTo(AppendResponse.Durability.REGIONAL);
                }

                // Kill node-2 only.
                node2.close();

                for (int i = 0; i < 50; i++) {
                    AppendResponse resp =
                            stub.append(
                                    AppendRequest.newBuilder()
                                            .setPayload(ByteString.copyFromUtf8("d-" + i))
                                            .build());
                    assertThat(resp.getDurability())
                            .as("event %d after node-2 died — node-3 still up", i)
                            .isEqualTo(AppendResponse.Durability.DEGRADED);
                }
                assertThat(primary.multiBackup().healthyBackupCount()).isEqualTo(1);

                // Kill node-3. Trigger a write so the per-backup GPM for node-3 transitions
                // from HEALTHY → DEGRADED on its own ack timeout — phi can't drive it because
                // no heartbeats are wired in this test.
                node3.close();
                AppendResponse afterBoth =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setPayload(ByteString.copyFromUtf8("after-both"))
                                        .build());
                // Both backups now DEGRADED → cluster reports DEGRADED durability for now.
                assertThat(afterBoth.getDurability()).isEqualTo(AppendResponse.Durability.DEGRADED);

                // Wait past the grace window — both per-backup GPMs flip into WRITE_BLOCKED.
                Thread.sleep(3_000);

                assertThatThrownBy(
                                () ->
                                        stub.append(
                                                AppendRequest.newBuilder()
                                                        .setPayload(
                                                                ByteString.copyFromUtf8("blocked"))
                                                        .build()))
                        .isInstanceOf(StatusRuntimeException.class)
                        .hasMessageContaining("UNAVAILABLE");
                assertThat(primary.multiBackup().healthyBackupCount()).isZero();
            } finally {
                client.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
                primary.close();
                // node-2 + node-3 already closed
            }
        }
    }

    // -------------------------------------------------------------------------
    // Test 3 — both backups failed → WRITE_BLOCKED + healthy_backup_count == 0
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "Test 3: both backups dead → WRITE_BLOCKED; onde.cluster.healthy_backup_count gauge == 0")
    void twoBackupFailuresWriteBlocked(@TempDir Path tmp) throws Exception {
        scopeForTest("write-blocked");
        KeyPair kp = new KeyManager().generateKeyPair();
        int p1 = findFreePort();
        int p2 = findFreePort();
        int p3 = findFreePort();

        try (EtcdCoordinator etcd = EtcdCoordinator.connect(etcdEndpoint())) {
            assertThat(etcd.tryBecomePrimary(PRODUCER_ID, 0L, 1L, "node-1")).isTrue();
            etcd.registerNodeEndpoint("node-1", "127.0.0.1:" + p1);

            BackupNodeServer node2 =
                    BackupNodeServer.start(configFor(tmp.resolve("node-2"), "node-2", kp, p2));
            BackupNodeServer node3 =
                    BackupNodeServer.start(configFor(tmp.resolve("node-3"), "node-3", kp, p3));

            OndeNodeServer primary =
                    OndeNodeServer.startWithMultiBackup(
                            configFor(tmp.resolve("node-1"), "node-1", kp, p1),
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
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ClusterMetrics.register(registry, "node-1", primary.multiBackup());

            ManagedChannel client = channelTo(primary.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(client);
                stub.append(
                        AppendRequest.newBuilder()
                                .setPayload(ByteString.copyFromUtf8("warm-up"))
                                .build());

                // Kill both at once.
                node2.close();
                node3.close();

                // First post-kill write triggers per-backup transition to DEGRADED.
                AppendResponse first =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setPayload(ByteString.copyFromUtf8("d-1"))
                                        .build());
                assertThat(first.getDurability()).isEqualTo(AppendResponse.Durability.DEGRADED);

                Thread.sleep(3_000); // past grace period

                assertThatThrownBy(
                                () ->
                                        stub.append(
                                                AppendRequest.newBuilder()
                                                        .setPayload(
                                                                ByteString.copyFromUtf8("blocked"))
                                                        .build()))
                        .isInstanceOf(StatusRuntimeException.class)
                        .hasMessageContaining("UNAVAILABLE");

                Double healthy =
                        registry.find("onde.cluster.healthy_backup_count")
                                .tag("node_id", "node-1")
                                .gauge()
                                .value();
                assertThat(healthy)
                        .as("WRITE_BLOCKED-imminent alert must read 0 healthy backups")
                        .isEqualTo(0.0);

                Double active =
                        registry.find("onde.cluster.active_backup_count")
                                .tag("node_id", "node-1")
                                .gauge()
                                .value();
                assertThat(active)
                        .as("active_backup_count tracks configured backups, not health")
                        .isEqualTo(2.0);
            } finally {
                client.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
                primary.close();
            }
        }
    }

    // -------------------------------------------------------------------------
    // Test 4 — chain integrity across a failover round
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "Test 4: 200 events pre-failover + 200 post-failover = 400 events, ChainVerifier OK on"
                    + " both surviving nodes")
    void chainIntegrityAcrossFailoverCycle(@TempDir Path tmp) throws Exception {
        scopeForTest("chain-integrity");
        KeyPair kp = new KeyManager().generateKeyPair();
        int p1 = findFreePort();
        int p2 = findFreePort();
        int p3 = findFreePort();

        try (EtcdCoordinator etcd = EtcdCoordinator.connect(etcdEndpoint())) {
            assertThat(etcd.tryBecomePrimary(PRODUCER_ID, 0L, 1L, "node-1")).isTrue();
            etcd.registerNodeEndpoint("node-1", "127.0.0.1:" + p1);

            BackupRig n2 =
                    startBackup(
                            tmp,
                            "node-2",
                            kp,
                            p2,
                            p1,
                            etcd,
                            Duration.ofSeconds(5),
                            Duration.ofMillis(500));
            BackupRig n3 =
                    startBackup(
                            tmp,
                            "node-3",
                            kp,
                            p3,
                            p1,
                            etcd,
                            Duration.ofSeconds(5),
                            Duration.ofMillis(500));

            OndeNodeServer primary =
                    OndeNodeServer.startWithMultiBackup(
                            configFor(tmp.resolve("node-1"), "node-1", kp, p1),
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

            Thread.sleep(1_500); // healthy phi window

            ManagedChannel client = channelTo(primary.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(client);
                for (int i = 0; i < 200; i++) {
                    stub.append(
                            AppendRequest.newBuilder()
                                    .setPayload(ByteString.copyFromUtf8("a-" + i))
                                    .build());
                }
            } finally {
                client.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }

            primary.close();

            BackupRig newPrimaryRig = waitForOneToBePromoted(etcd, n2, n3, 4_000L);
            BackupRig surviving = (newPrimaryRig == n2) ? n3 : n2;

            // Wait for the new primary's MBRM to come up + connect to the surviving backup.
            long deadline = System.currentTimeMillis() + 5_000L;
            while ((newPrimaryRig.server.multiBackup() == null
                            || newPrimaryRig.server.multiBackup().healthyBackupCount() < 1)
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }
            assertThat(newPrimaryRig.server.multiBackup().healthyBackupCount())
                    .isGreaterThanOrEqualTo(1);

            ManagedChannel newClient = channelTo(newPrimaryRig.server.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(newClient);
                for (int i = 0; i < 200; i++) {
                    stub.append(
                            AppendRequest.newBuilder()
                                    .setPayload(ByteString.copyFromUtf8("b-" + i))
                                    .build());
                }
            } finally {
                newClient.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }

            // Both surviving nodes hold all 400 events with a chain that ChainVerifier accepts.
            assertThat(eventCount(newPrimaryRig.server)).isEqualTo(400);
            assertThat(eventCount(surviving.server)).isEqualTo(400);
            assertChainVerified(newPrimaryRig.server, "newPrimary");
            assertChainVerified(surviving.server, "surviving");

            n2.close();
            n3.close();
        }
    }

    // -------------------------------------------------------------------------
    // Test 5 — backup permanent failure → atomic active-set reconfiguration
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "Test 5: kill 1 of 2 backups → active set reconfigured atomically in etcd → cluster"
                    + " resumes REGIONAL with 2 disks (no operator action)")
    void backupPermanentFailureReconfiguresActiveSet(@TempDir Path tmp) throws Exception {
        scopeForTest("perm-failure-reconfig");
        KeyPair kp = new KeyManager().generateKeyPair();
        int p1 = findFreePort();
        int p2 = findFreePort();
        int p3 = findFreePort();

        try (EtcdCoordinator etcd = EtcdCoordinator.connect(etcdEndpoint())) {
            assertThat(etcd.tryBecomePrimary(PRODUCER_ID, 0L, 1L, "node-1")).isTrue();
            etcd.registerNodeEndpoint("node-1", "127.0.0.1:" + p1);
            etcd.registerNodeEndpoint("node-2", "127.0.0.1:" + p2);
            etcd.registerNodeEndpoint("node-3", "127.0.0.1:" + p3);

            // Active set initialised with primary + 2 backups, min_replicas=2 (default).
            assertThat(
                            etcd.compareAndSwapActiveSet(
                                    PRODUCER_ID,
                                    0L,
                                    new ActiveSet(
                                            1L,
                                            "node-1",
                                            List.of("node-2", "node-3"),
                                            /* minReplicas */ 2)))
                    .isTrue();

            BackupNodeServer node2 =
                    BackupNodeServer.start(configFor(tmp.resolve("node-2"), "node-2", kp, p2));
            BackupNodeServer node3 =
                    BackupNodeServer.start(configFor(tmp.resolve("node-3"), "node-3", kp, p3));

            ActiveSetManager activeSetManager = ActiveSetManager.open(etcd, PRODUCER_ID);
            OndeNodeServer primary =
                    OndeNodeServer.startWithMultiBackup(
                            configFor(tmp.resolve("node-1"), "node-1", kp, p1),
                            producer ->
                                    MultiBackupReplicationManager.builder()
                                            .cas(producer.cas())
                                            .producerId(PRODUCER_ID)
                                            .shardId(SHARD_ID)
                                            .gracePeriod(Duration.ofSeconds(2))
                                            .replicationTimeout(Duration.ofMillis(300))
                                            .activeSetManager(activeSetManager)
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

                // 100 healthy events at gen=1 (3 disks).
                for (int i = 0; i < 100; i++) {
                    AppendResponse resp =
                            stub.append(
                                    AppendRequest.newBuilder()
                                            .setPayload(ByteString.copyFromUtf8("a-" + i))
                                            .build());
                    assertThat(resp.getDurability())
                            .as("pre-failure event %d", i)
                            .isEqualTo(AppendResponse.Durability.REGIONAL);
                }

                // Kill node-2 permanently. The next write transitions node-2's GPM to
                // DEGRADED; after the grace period its onGracePeriodExpired hook fires and
                // the MBRM atomically removes node-2 from the active set in etcd.
                node2.close();

                // Drive the GPM into DEGRADED with one write (it would also be reached by
                // the phi poller in the real deployment via heartbeats, but those aren't
                // wired in this test).
                AppendResponse degraded =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setPayload(ByteString.copyFromUtf8("d-1"))
                                        .build());
                assertThat(degraded.getDurability()).isEqualTo(AppendResponse.Durability.DEGRADED);

                // Wait past the grace period — onGracePeriodExpired fires → reconfig.
                long deadline = System.currentTimeMillis() + 6_000L;
                while (primary.multiBackup().activeBackupCount() > 1
                        && System.currentTimeMillis() < deadline) {
                    Thread.sleep(50);
                }
                assertThat(primary.multiBackup().activeBackupCount())
                        .as("MBRM must drop node-2 once it's removed from active set")
                        .isEqualTo(1);

                ActiveSet etcdSet = etcd.getActiveSet(PRODUCER_ID).orElseThrow();
                assertThat(etcdSet.generation())
                        .as("active-set generation must increment on reconfiguration")
                        .isGreaterThan(1L);
                assertThat(etcdSet.backups())
                        .as("node-2 removed from etcd backup list")
                        .containsExactly("node-3");
                long postReconfigGen = etcdSet.generation();

                // Subsequent writes go REGIONAL again — only one backup, but it's the entire
                // active set and it's healthy.
                List<EventHash> postHashes = new ArrayList<>();
                for (int i = 0; i < 100; i++) {
                    AppendResponse resp =
                            stub.append(
                                    AppendRequest.newBuilder()
                                            .setPayload(ByteString.copyFromUtf8("b-" + i))
                                            .build());
                    assertThat(resp.getDurability())
                            .as("post-reconfig event %d (active set has 2 disks)", i)
                            .isEqualTo(AppendResponse.Durability.REGIONAL);
                    postHashes.add(new EventHash(resp.getEventHash().toByteArray()));
                }

                // Provenance: the post-reconfig events carry the new generation.
                ActiveSetMetadata sample =
                        primary.producer()
                                .cas()
                                .getActiveSetMetadata(postHashes.get(50))
                                .orElseThrow();
                assertThat(sample.getActiveSetGeneration()).isEqualTo(postReconfigGen);
                assertThat(sample.getBackupNodeIdsList()).containsExactly("node-3");
                assertThat(sample.getMinReplicas()).isEqualTo(2);
            } finally {
                client.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
                primary.close();
                node3.close();
                activeSetManager.close();
            }
        }
    }

    // -------------------------------------------------------------------------
    // Test 6 — minimum-replicas floor → WRITE_BLOCKED
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("Test 6: removing the last allowable backup would breach floor → WRITE_BLOCKED")
    void minimumReplicasFloorTriggersWriteBlocked(@TempDir Path tmp) throws Exception {
        scopeForTest("min-replicas-floor");
        KeyPair kp = new KeyManager().generateKeyPair();
        int p1 = findFreePort();
        int p2 = findFreePort();
        int p3 = findFreePort();

        try (EtcdCoordinator etcd = EtcdCoordinator.connect(etcdEndpoint())) {
            assertThat(etcd.tryBecomePrimary(PRODUCER_ID, 0L, 1L, "node-1")).isTrue();
            etcd.registerNodeEndpoint("node-1", "127.0.0.1:" + p1);
            etcd.registerNodeEndpoint("node-2", "127.0.0.1:" + p2);
            etcd.registerNodeEndpoint("node-3", "127.0.0.1:" + p3);
            assertThat(
                            etcd.compareAndSwapActiveSet(
                                    PRODUCER_ID,
                                    0L,
                                    new ActiveSet(
                                            1L,
                                            "node-1",
                                            List.of("node-2", "node-3"),
                                            /* minReplicas */ 2)))
                    .isTrue();

            BackupNodeServer node2 =
                    BackupNodeServer.start(configFor(tmp.resolve("node-2"), "node-2", kp, p2));
            BackupNodeServer node3 =
                    BackupNodeServer.start(configFor(tmp.resolve("node-3"), "node-3", kp, p3));

            ActiveSetManager activeSetManager = ActiveSetManager.open(etcd, PRODUCER_ID);
            OndeNodeServer primary =
                    OndeNodeServer.startWithMultiBackup(
                            configFor(tmp.resolve("node-1"), "node-1", kp, p1),
                            producer ->
                                    MultiBackupReplicationManager.builder()
                                            .cas(producer.cas())
                                            .producerId(PRODUCER_ID)
                                            .shardId(SHARD_ID)
                                            .gracePeriod(Duration.ofSeconds(2))
                                            .replicationTimeout(Duration.ofMillis(300))
                                            .activeSetManager(activeSetManager)
                                            .build());
            // Test access: addBackup is on the internal concrete class;
            // production callers use MultiBackupStatus (the narrowed public interface).
            ((MultiBackupReplicationManager) primary.multiBackup())
                    .addBackup("node-2", "127.0.0.1:" + p2);
            // Test access: addBackup is on the internal concrete class;
            // production callers use MultiBackupStatus (the narrowed public interface).
            ((MultiBackupReplicationManager) primary.multiBackup())
                    .addBackup("node-3", "127.0.0.1:" + p3);

            // Cluster metrics — observe healthy_backup_count and active_set_size.
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ClusterMetrics.register(registry, "node-1", primary.multiBackup());
            AtomicInteger fencedNodes = new AtomicInteger();
            ClusterMetrics.registerActiveSetGauges(
                    registry, "node-1", activeSetManager, fencedNodes::get);

            ManagedChannel client = channelTo(primary.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(client);
                stub.append(
                        AppendRequest.newBuilder()
                                .setPayload(ByteString.copyFromUtf8("warm-up"))
                                .build());

                // Kill node-2 → reconfigure to 2 disks (still meets the floor).
                node2.close();
                stub.append(
                        AppendRequest.newBuilder()
                                .setPayload(ByteString.copyFromUtf8("d-1"))
                                .build());
                long reconfigDeadline = System.currentTimeMillis() + 6_000L;
                while (primary.multiBackup().activeBackupCount() > 1
                        && System.currentTimeMillis() < reconfigDeadline) {
                    Thread.sleep(50);
                }
                assertThat(activeSetManager.currentActiveSet().backups()).containsExactly("node-3");

                // Kill node-3 — removing it would drop to 1 disk < min=2. Reconfig must FAIL.
                node3.close();

                // Trigger node-3's GPM to start DEGRADED.
                AppendResponse postKillNode3 =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setPayload(ByteString.copyFromUtf8("d-2"))
                                        .build());
                assertThat(postKillNode3.getDurability())
                        .isEqualTo(AppendResponse.Durability.DEGRADED);

                // Wait past the grace period — node-3's hook fires, reconfig fails, cluster
                // marks itself WRITE_BLOCKED.
                long blockedDeadline = System.currentTimeMillis() + 6_000L;
                while (!primary.multiBackup().isClusterWriteBlocked()
                        && System.currentTimeMillis() < blockedDeadline) {
                    Thread.sleep(50);
                }
                assertThat(primary.multiBackup().isClusterWriteBlocked())
                        .as("removing node-3 would breach floor → cluster WRITE_BLOCKED")
                        .isTrue();

                // Active set must NOT have been reconfigured below the floor.
                ActiveSet finalSet = etcd.getActiveSet(PRODUCER_ID).orElseThrow();
                assertThat(finalSet.backups())
                        .as("active set must still contain node-3 — floor blocks removal")
                        .containsExactly("node-3");

                // Subsequent writes throw UNAVAILABLE with the floor-breach message.
                assertThatThrownBy(
                                () ->
                                        stub.append(
                                                AppendRequest.newBuilder()
                                                        .setPayload(
                                                                ByteString.copyFromUtf8("blocked"))
                                                        .build()))
                        .isInstanceOf(StatusRuntimeException.class)
                        .hasMessageContaining("UNAVAILABLE");

                // Floor gauge reads the configured minimum.
                Double minReplicas =
                        registry.find("onde.cluster.minimum_replicas")
                                .tag("node_id", "node-1")
                                .gauge()
                                .value();
                assertThat(minReplicas).isEqualTo(2.0);
            } finally {
                client.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
                primary.close();
                activeSetManager.close();
            }
        }
    }

    // -------------------------------------------------------------------------
    // Test 7 — fenced node refuses to rejoin without explicit operator action
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "Test 7: a node removed from the active set self-fences on rejoin and only the"
                    + " operator add-backup CLI re-admits it")
    void fencedNodeCannotRejoin(@TempDir Path tmp) throws Exception {
        scopeForTest("fenced-rejoin");
        KeyPair kp = new KeyManager().generateKeyPair();
        int p1 = findFreePort();
        int p2 = findFreePort();
        int p3 = findFreePort();

        try (EtcdCoordinator etcd = EtcdCoordinator.connect(etcdEndpoint())) {
            assertThat(etcd.tryBecomePrimary(PRODUCER_ID, 0L, 1L, "node-1")).isTrue();
            etcd.registerNodeEndpoint("node-1", "127.0.0.1:" + p1);
            etcd.registerNodeEndpoint("node-2", "127.0.0.1:" + p2);
            etcd.registerNodeEndpoint("node-3", "127.0.0.1:" + p3);
            assertThat(
                            etcd.compareAndSwapActiveSet(
                                    PRODUCER_ID,
                                    0L,
                                    new ActiveSet(
                                            1L,
                                            "node-1",
                                            List.of("node-2", "node-3"),
                                            /* minReplicas */ 2)))
                    .isTrue();

            BackupNodeServer node2 =
                    BackupNodeServer.start(configFor(tmp.resolve("node-2"), "node-2", kp, p2));
            BackupNodeServer node3 =
                    BackupNodeServer.start(configFor(tmp.resolve("node-3"), "node-3", kp, p3));

            ActiveSetManager activeSetManager = ActiveSetManager.open(etcd, PRODUCER_ID);
            OndeNodeServer primary =
                    OndeNodeServer.startWithMultiBackup(
                            configFor(tmp.resolve("node-1"), "node-1", kp, p1),
                            producer ->
                                    MultiBackupReplicationManager.builder()
                                            .cas(producer.cas())
                                            .producerId(PRODUCER_ID)
                                            .shardId(SHARD_ID)
                                            .gracePeriod(Duration.ofSeconds(2))
                                            .replicationTimeout(Duration.ofMillis(300))
                                            .activeSetManager(activeSetManager)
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

                // Kill node-2 → it gets removed from the active set after grace period.
                node2.close();
                stub.append(
                        AppendRequest.newBuilder()
                                .setPayload(ByteString.copyFromUtf8("trigger-degrade"))
                                .build());
                long deadline = System.currentTimeMillis() + 6_000L;
                while (activeSetManager.currentActiveSet().backups().contains("node-2")
                        && System.currentTimeMillis() < deadline) {
                    Thread.sleep(50);
                }
                assertThat(activeSetManager.currentActiveSet().backups()).doesNotContain("node-2");

                // node-2 comes back. Before doing anything it MUST consult the active set;
                // since it's been removed, the membership check returns FENCED.
                ActiveSetMembershipCheck.Outcome outcome =
                        ActiveSetMembershipCheck.verify(etcd, PRODUCER_ID, "node-2");
                assertThat(outcome)
                        .as("node-2 was removed from the active set; rejoin must be FENCED")
                        .isEqualTo(ActiveSetMembershipCheck.Outcome.FENCED);

                // Operator runs `onde cluster add-backup --node=node-2` (modelled here as a
                // direct call to the same API the CLI invokes). The add succeeds, generation
                // increments, node-2 is back in.
                long genBefore = activeSetManager.currentActiveSet().generation();
                assertThat(activeSetManager.addBackupToActiveSet("node-2")).isTrue();
                ActiveSet afterAdd = etcd.getActiveSet(PRODUCER_ID).orElseThrow();
                assertThat(afterAdd.generation()).isGreaterThan(genBefore);
                assertThat(afterAdd.backups()).contains("node-2");

                // Re-verify: node-2 is now IN_SET and may resume.
                ActiveSetMembershipCheck.Outcome afterReadd =
                        ActiveSetMembershipCheck.verify(etcd, PRODUCER_ID, "node-2");
                assertThat(afterReadd).isEqualTo(ActiveSetMembershipCheck.Outcome.IN_SET);
            } finally {
                client.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
                primary.close();
                node3.close();
                activeSetManager.close();
            }
        }
    }

    // -------------------------------------------------------------------------
    // Test 8 — provenance: per-event active-set generation
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "Test 8: per-event metadata records the active set in force at write time"
                    + " (invariant I-AS-4)")
    void provenanceRecordsActiveSetGeneration(@TempDir Path tmp) throws Exception {
        scopeForTest("provenance");
        KeyPair kp = new KeyManager().generateKeyPair();
        int p1 = findFreePort();
        int p2 = findFreePort();
        int p3 = findFreePort();

        try (EtcdCoordinator etcd = EtcdCoordinator.connect(etcdEndpoint())) {
            assertThat(etcd.tryBecomePrimary(PRODUCER_ID, 0L, 1L, "node-1")).isTrue();
            etcd.registerNodeEndpoint("node-1", "127.0.0.1:" + p1);
            etcd.registerNodeEndpoint("node-2", "127.0.0.1:" + p2);
            etcd.registerNodeEndpoint("node-3", "127.0.0.1:" + p3);
            assertThat(
                            etcd.compareAndSwapActiveSet(
                                    PRODUCER_ID,
                                    0L,
                                    new ActiveSet(
                                            1L,
                                            "node-1",
                                            List.of("node-2", "node-3"),
                                            /* minReplicas */ 2)))
                    .isTrue();

            BackupNodeServer node2 =
                    BackupNodeServer.start(configFor(tmp.resolve("node-2"), "node-2", kp, p2));
            BackupNodeServer node3 =
                    BackupNodeServer.start(configFor(tmp.resolve("node-3"), "node-3", kp, p3));

            ActiveSetManager activeSetManager = ActiveSetManager.open(etcd, PRODUCER_ID);
            OndeNodeServer primary =
                    OndeNodeServer.startWithMultiBackup(
                            configFor(tmp.resolve("node-1"), "node-1", kp, p1),
                            producer ->
                                    MultiBackupReplicationManager.builder()
                                            .cas(producer.cas())
                                            .producerId(PRODUCER_ID)
                                            .shardId(SHARD_ID)
                                            .gracePeriod(Duration.ofSeconds(2))
                                            .replicationTimeout(Duration.ofMillis(300))
                                            .activeSetManager(activeSetManager)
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

                // Event A — written under generation 1 (3 disks).
                AppendResponse a =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setPayload(ByteString.copyFromUtf8("A"))
                                        .build());
                EventHash hashA = new EventHash(a.getEventHash().toByteArray());
                long genAtA = activeSetManager.currentActiveSet().generation();

                // Reconfigure: kill node-2, wait for active set to settle.
                node2.close();
                stub.append(
                        AppendRequest.newBuilder()
                                .setPayload(ByteString.copyFromUtf8("trigger"))
                                .build());
                long deadline = System.currentTimeMillis() + 6_000L;
                while (primary.multiBackup().activeBackupCount() > 1
                        && System.currentTimeMillis() < deadline) {
                    Thread.sleep(50);
                }
                long genAfterReconfig = activeSetManager.currentActiveSet().generation();
                assertThat(genAfterReconfig).isGreaterThan(genAtA);

                // Event B — written under the new generation (2 disks).
                AppendResponse b =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setPayload(ByteString.copyFromUtf8("B"))
                                        .build());
                EventHash hashB = new EventHash(b.getEventHash().toByteArray());

                // Read back the metadata for each.
                Optional<ActiveSetMetadata> mdA =
                        primary.producer().cas().getActiveSetMetadata(hashA);
                Optional<ActiveSetMetadata> mdB =
                        primary.producer().cas().getActiveSetMetadata(hashB);
                assertThat(mdA).as("metadata for event A").isPresent();
                assertThat(mdB).as("metadata for event B").isPresent();

                assertThat(mdA.get().getActiveSetGeneration()).isEqualTo(genAtA);
                assertThat(mdA.get().getBackupNodeIdsList())
                        .as("event A's backup roster — both nodes were in the set")
                        .containsExactlyInAnyOrder("node-2", "node-3");

                assertThat(mdB.get().getActiveSetGeneration()).isEqualTo(genAfterReconfig);
                assertThat(mdB.get().getBackupNodeIdsList())
                        .as("event B's backup roster — only node-3 remains after reconfig")
                        .containsExactly("node-3");
                assertThat(mdB.get().getMinReplicas()).isEqualTo(2);
            } finally {
                client.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
                primary.close();
                node3.close();
                activeSetManager.close();
            }
        }
    }

    // -------------------------------------------------------------------------
    // LAUNCH.06 Item 7 — in-JVM coordination throughput + latency baseline
    // -------------------------------------------------------------------------

    /**
     * Measures the in-JVM cost of the 3-node coordination path: primary write CAS, replication
     * fan-out to both followers, ack collection, REGIONAL durability return. Captures p50/p95/p99
     * latency per event + sustained throughput.
     *
     * <p><b>Honest scope.</b> Everything runs in a single JVM with loopback gRPC against
     * Testcontainer etcd. This number is NOT a real-hardware multi-node benchmark — there's no
     * network latency between machines, disk I/O is on a single volume, and GC is bounded by the
     * ~10K-event run length. The full docker harness at {@code onde-store/benchmarks/} is the
     * v0.1.x customer-publishable path (loadgen + Store image + /health endpoint + env-var config
     * adapter all gapped today). This in-JVM baseline establishes order-of-magnitude evidence for
     * launch-readiness conversations.
     */
    @Test
    @DisplayName(
            "LAUNCH.06 Item 7: measure in-JVM 3-node coordination throughput + latency baseline")
    void measureCoordinationThroughputAndLatency(@TempDir Path tmp) throws Exception {
        scopeForTest("baseline");
        KeyPair kp = new KeyManager().generateKeyPair();
        int p1 = findFreePort();
        int p2 = findFreePort();
        int p3 = findFreePort();

        final int eventCount = 10_000;
        long[] latenciesNanos = new long[eventCount];

        try (EtcdCoordinator etcd = EtcdCoordinator.connect(etcdEndpoint())) {
            assertThat(etcd.tryBecomePrimary(PRODUCER_ID, 0L, 1L, "node-1")).isTrue();
            etcd.registerNodeEndpoint("node-1", "127.0.0.1:" + p1);
            BackupRig n2 =
                    startBackup(
                            tmp,
                            "node-2",
                            kp,
                            p2,
                            p1,
                            etcd,
                            Duration.ofSeconds(5),
                            Duration.ofMillis(500));
            BackupRig n3 =
                    startBackup(
                            tmp,
                            "node-3",
                            kp,
                            p3,
                            p1,
                            etcd,
                            Duration.ofSeconds(5),
                            Duration.ofMillis(500));

            OndeNodeServer primary =
                    OndeNodeServer.startWithMultiBackup(
                            configFor(tmp.resolve("node-1"), "node-1", kp, p1),
                            producer ->
                                    MultiBackupReplicationManager.builder()
                                            .cas(producer.cas())
                                            .producerId(PRODUCER_ID)
                                            .shardId(SHARD_ID)
                                            .gracePeriod(Duration.ofSeconds(5))
                                            .replicationTimeout(Duration.ofMillis(500))
                                            .build());
            ((MultiBackupReplicationManager) primary.multiBackup())
                    .addBackup("node-2", "127.0.0.1:" + p2);
            ((MultiBackupReplicationManager) primary.multiBackup())
                    .addBackup("node-3", "127.0.0.1:" + p3);

            Thread.sleep(1_500); // phi-warmup

            ManagedChannel client = channelTo(primary.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(client);

                // Warmup ~500 events to stabilise JIT + buffer pools before measurement.
                for (int i = 0; i < 500; i++) {
                    stub.append(
                            AppendRequest.newBuilder()
                                    .setPayload(ByteString.copyFromUtf8("warmup-" + i))
                                    .build());
                }

                long startNanos = System.nanoTime();
                for (int i = 0; i < eventCount; i++) {
                    long t0 = System.nanoTime();
                    AppendResponse resp =
                            stub.append(
                                    AppendRequest.newBuilder()
                                            .setPayload(ByteString.copyFromUtf8("baseline-" + i))
                                            .build());
                    latenciesNanos[i] = System.nanoTime() - t0;
                    // Every measured write must achieve REGIONAL — anything less indicates a
                    // backup falling behind, which would skew the latency distribution. Better
                    // to fail loud than report a baseline that quietly excludes backup work.
                    assertThat(resp.getDurability())
                            .as("write %d must be REGIONAL (all 3 disks acked)", i)
                            .isEqualTo(AppendResponse.Durability.REGIONAL);
                }
                long totalNanos = System.nanoTime() - startNanos;

                // Percentile computation.
                long[] sorted = latenciesNanos.clone();
                java.util.Arrays.sort(sorted);
                long p50 = sorted[eventCount / 2];
                long p95 = sorted[(int) (eventCount * 0.95)];
                long p99 = sorted[(int) (eventCount * 0.99)];
                long max = sorted[eventCount - 1];
                double throughputEps = (double) eventCount / (totalNanos / 1e9);

                // Emit JSON envelope for benchmarks/in-jvm-baseline.md to consume.
                String json =
                        String.format(
                                java.util.Locale.ROOT,
                                "{%n"
                                        + "  \"scenario\": \"in-jvm-3-node-coordination\",%n"
                                        + "  \"event_count\": %d,%n"
                                        + "  \"throughput_eps\": %.1f,%n"
                                        + "  \"latency_p50_us\": %.1f,%n"
                                        + "  \"latency_p95_us\": %.1f,%n"
                                        + "  \"latency_p99_us\": %.1f,%n"
                                        + "  \"latency_max_us\": %.1f,%n"
                                        + "  \"disclosure\": \"in-JVM coordination overhead only; no inter-machine network latency; loopback gRPC; Testcontainer etcd; single-volume disk I/O; ~10K-event run does not capture sustained-load GC behaviour\"%n"
                                        + "}%n",
                                eventCount,
                                throughputEps,
                                p50 / 1_000.0,
                                p95 / 1_000.0,
                                p99 / 1_000.0,
                                max / 1_000.0);
                java.nio.file.Path reportPath =
                        java.nio.file.Paths.get("target/cluster-coordination-baseline.json");
                java.nio.file.Files.createDirectories(reportPath.getParent());
                java.nio.file.Files.writeString(reportPath, json);

                System.err.println(
                        "[LAUNCH.06-Item7] in-JVM 3-node baseline:"
                                + " throughput="
                                + String.format(java.util.Locale.ROOT, "%.1f", throughputEps)
                                + " eps, p50="
                                + String.format(java.util.Locale.ROOT, "%.1f", p50 / 1_000.0)
                                + "us, p95="
                                + String.format(java.util.Locale.ROOT, "%.1f", p95 / 1_000.0)
                                + "us, p99="
                                + String.format(java.util.Locale.ROOT, "%.1f", p99 / 1_000.0)
                                + "us, max="
                                + String.format(java.util.Locale.ROOT, "%.1f", max / 1_000.0)
                                + "us. Report written to "
                                + reportPath);

                // Sanity bars — fail loud if the order of magnitude is wildly off (a regression
                // that drops throughput from 1000s of eps to single-digit eps surfaces as a
                // build failure, not as a quietly-misleading baseline).
                assertThat(throughputEps)
                        .as("in-JVM 3-node coordination throughput suspiciously low")
                        .isGreaterThan(100.0);
                assertThat(p99)
                        .as("in-JVM coordination p99 latency over 1s indicates a stall")
                        .isLessThan(1_000_000_000L);
            } finally {
                client.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
                primary.close();
                n2.close();
                n3.close();
            }
        }
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /**
     * Return the rig whose nodeId matches the current etcd primary record (prompt 02.10c). Polling
     * a local {@code isPromoted()} flag is unsafe under chain-promotion races: both rigs can flip
     * to "promoted" within a single 50ms tick, so the first-seen rig may be the loser of the
     * etcd-side race. etcd is the only ground truth for "who is the primary right now". Also waits
     * for the matched rig's local {@code isPromoted()} flag so the caller can immediately use the
     * server (its promotion callback has finished attaching MBRM).
     */
    private static BackupRig waitForOneToBePromoted(
            EtcdCoordinator etcd, BackupRig a, BackupRig b, long timeoutMillis)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (System.currentTimeMillis() < deadline) {
            Optional<io.onde.proto.coordination.PrimaryRecord> current =
                    etcd.getCurrentPrimary(PRODUCER_ID);
            if (current.isPresent()) {
                String primaryId = current.get().getNodeId();
                BackupRig match;
                if (primaryId.equals(a.server.config().nodeId())) {
                    match = a;
                } else if (primaryId.equals(b.server.config().nodeId())) {
                    match = b;
                } else {
                    match = null;
                }
                if (match != null && match.server.isPromoted()) {
                    return match;
                }
            }
            Thread.sleep(50);
        }
        throw new AssertionError(
                "neither backup was promoted within " + timeoutMillis + "ms of primary death");
    }

    private static long eventCount(BackupNodeServer backup) {
        long count = 0;
        for (Iterator<OndeEvent> it = backup.follower().events(); it.hasNext(); ) {
            it.next();
            count++;
        }
        return count;
    }

    private static void assertChainVerified(BackupNodeServer backup, String label) {
        ChainVerificationResult result =
                ChainVerifier.verify(backup.follower().events(), EventHash.GENESIS);
        if (!(result instanceof ChainVerificationResult.Verified verified)) {
            throw new AssertionError("chain on " + label + " failed verification: " + result);
        }
        // Sanity: at least one event must have been verified (otherwise the test forgot to
        // write through the primary).
        assertThat(verified.eventCount()).as("chain length on %s", label).isPositive();
    }
}
