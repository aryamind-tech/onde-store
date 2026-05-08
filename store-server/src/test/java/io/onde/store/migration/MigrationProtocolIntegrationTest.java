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
package io.onde.store.migration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.onde.proto.AppendRequest;
import io.onde.proto.AppendResponse;
import io.onde.proto.OndeNodeServiceGrpc;
import io.onde.proto.coordination.PrimaryRecord;
import io.onde.proto.migration.MigrationProgress;
import io.onde.proto.migration.MigrationRequest;
import io.onde.proto.migration.OndeMigrationServiceGrpc;
import io.onde.protocol.codec.OndeEventCodec;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.OndeNodeServer;
import io.onde.store.OndeNodeServerConfig;
import io.onde.store.coordination.InMemoryCoordinationStore;
import io.onde.store.crypto.KeyManager;
import io.onde.store.segment.OndeSegment;
import io.onde.verify.chain.ChainVerificationResult;
import io.onde.verify.chain.ChainVerifier;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * End-to-end coverage of the producer-migration protocol (T15, prompt 04.05). Two in-process Onde
 * node servers + an {@link InMemoryCoordinationStore} exercise the four acceptance criteria from
 * the prompt:
 *
 * <ol>
 *   <li>Happy path — 200 events migrate from node-1 to node-2 without loss; chain verifies on the
 *       target; etcd PrimaryRecord advances to gen N+1; source rejects further appends.
 *   <li>Target unreachable — source rolls back, unfreezes, and resumes writes; etcd unchanged.
 *   <li>Post-commit invariant — after a successful migration the source's PrimarySelfCheck would
 *       observe FENCED; etcd shows exactly one primary (the target).
 *   <li>Concurrent migration — second {@code Migrate} call rejected with a clear "already in
 *       flight" detail.
 * </ol>
 */
class MigrationProtocolIntegrationTest {

    private static final String PRODUCER = "payments";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 16L * 1024 * 1024;

    // -------------------------------------------------------------------------
    // Test 1: happy path
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("200 events migrate node-1 → node-2; chain verifies; source becomes read-only")
    void happyPath(@TempDir Path tmp) throws Exception {
        InMemoryCoordinationStore etcd = new InMemoryCoordinationStore();
        KeyPair kp = new KeyManager().generateKeyPair();

        int sourcePort = freePort();
        int targetPort = freePort();
        try (OndeNodeServer source = startNode(tmp, "node-1", sourcePort, kp, etcd);
                OndeNodeServer target = startNode(tmp, "node-2", targetPort, kp, etcd)) {

            etcd.registerNodeEndpoint("node-1", "127.0.0.1:" + sourcePort);
            etcd.registerNodeEndpoint("node-2", "127.0.0.1:" + targetPort);
            // Seed the primary record so we have a generation to advance from.
            assertThat(etcd.tryBecomePrimary(PRODUCER, 0, 1, "node-1")).isTrue();

            // Append 200 events through node-1's gRPC append.
            EventHash sourceHeadBefore = appendN(source, 200);

            // Drive the migration.
            List<MigrationProgress> progress = invokeMigrate(source, target, "node-1", "node-2");
            assertThat(progress)
                    .extracting(MigrationProgress::getState)
                    .containsSubsequence(
                            MigrationProgress.State.STATE_FREEZING,
                            MigrationProgress.State.STATE_TRANSFERRING,
                            MigrationProgress.State.STATE_VERIFYING,
                            MigrationProgress.State.STATE_COMMITTING,
                            MigrationProgress.State.STATE_COMPLETE);
            MigrationProgress last = progress.get(progress.size() - 1);
            assertThat(last.getState()).isEqualTo(MigrationProgress.State.STATE_COMPLETE);
            assertThat(last.getGenerationAfter()).isEqualTo(2L);
            assertThat(last.getEventsTransferred()).isEqualTo(200L);

            // etcd primary advanced to {node-2, 2}.
            Optional<PrimaryRecord> primary = etcd.getCurrentPrimary(PRODUCER);
            assertThat(primary).isPresent();
            assertThat(primary.get().getNodeId()).isEqualTo("node-2");
            assertThat(primary.get().getGeneration()).isEqualTo(2L);

            // Source's chain head is unchanged (no events written during migration).
            assertThat(source.producer().currentHead()).isEqualTo(sourceHeadBefore);

            // Target's staging dir contains a verifiable chain that ends at the source's head.
            Path stagingRoot = tmp.resolve("node-2").resolve("migration-staging");
            EventHash targetHead = verifyStagedChain(stagingRoot, 200);
            assertThat(targetHead).isEqualTo(sourceHeadBefore);

            // Source is now frozen — append rejected with FAILED_PRECONDITION.
            ManagedChannel ch = channelTo(sourcePort);
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(ch);
                assertThatThrownBy(
                                () ->
                                        stub.append(
                                                AppendRequest.newBuilder()
                                                        .setPayload(
                                                                ByteString.copyFromUtf8(
                                                                        "post-migration"))
                                                        .build()))
                        .isInstanceOf(StatusRuntimeException.class)
                        .extracting(t -> ((StatusRuntimeException) t).getStatus().getCode())
                        .isEqualTo(Status.Code.FAILED_PRECONDITION);
            } finally {
                ch.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
        }
    }

    // -------------------------------------------------------------------------
    // Test 2: target unreachable → source rolls back
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("target unreachable: source rolls back, unfreezes, resumes writes; etcd unchanged")
    void targetUnreachableRollback(@TempDir Path tmp) throws Exception {
        InMemoryCoordinationStore etcd = new InMemoryCoordinationStore();
        KeyPair kp = new KeyManager().generateKeyPair();
        int sourcePort = freePort();
        int unreachableTargetPort = freePort(); // not bound to any server

        try (OndeNodeServer source = startNode(tmp, "node-1", sourcePort, kp, etcd)) {
            etcd.registerNodeEndpoint("node-1", "127.0.0.1:" + sourcePort);
            etcd.registerNodeEndpoint("node-2", "127.0.0.1:" + unreachableTargetPort);
            assertThat(etcd.tryBecomePrimary(PRODUCER, 0, 1, "node-1")).isTrue();
            appendN(source, 50);

            // Drive a migration whose target endpoint nothing is listening on.
            List<MigrationProgress> progress = invokeMigrate(source, null, "node-1", "node-2");
            MigrationProgress last = progress.get(progress.size() - 1);
            assertThat(last.getState()).isEqualTo(MigrationProgress.State.STATE_FAILED);

            // etcd primary is unchanged — no CAS happened.
            PrimaryRecord pr = etcd.getCurrentPrimary(PRODUCER).orElseThrow();
            assertThat(pr.getNodeId()).isEqualTo("node-1");
            assertThat(pr.getGeneration()).isEqualTo(1L);

            // Migration lock has been released (current holder is empty).
            assertThat(etcd.currentMigrationLockHolder(PRODUCER)).isEmpty();

            // Source resumes accepting writes.
            ManagedChannel ch = channelTo(sourcePort);
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(ch);
                AppendResponse resp =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setPayload(ByteString.copyFromUtf8("after-rollback"))
                                        .build());
                assertThat(resp.getEventHash().size()).isEqualTo(EventHash.LENGTH);
            } finally {
                ch.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
        }
    }

    // -------------------------------------------------------------------------
    // Test 3: post-commit — no split brain
    // -------------------------------------------------------------------------

    @Test
    @DisplayName(
            "after commit, etcd shows exactly one primary (target); source's old gen is fenced")
    void postCommitInvariant(@TempDir Path tmp) throws Exception {
        InMemoryCoordinationStore etcd = new InMemoryCoordinationStore();
        KeyPair kp = new KeyManager().generateKeyPair();
        int sourcePort = freePort();
        int targetPort = freePort();
        try (OndeNodeServer source = startNode(tmp, "node-1", sourcePort, kp, etcd);
                OndeNodeServer target = startNode(tmp, "node-2", targetPort, kp, etcd)) {
            etcd.registerNodeEndpoint("node-1", "127.0.0.1:" + sourcePort);
            etcd.registerNodeEndpoint("node-2", "127.0.0.1:" + targetPort);
            assertThat(etcd.tryBecomePrimary(PRODUCER, 0, 1, "node-1")).isTrue();
            appendN(source, 25);

            List<MigrationProgress> progress = invokeMigrate(source, target, "node-1", "node-2");
            assertThat(progress.get(progress.size() - 1).getState())
                    .isEqualTo(MigrationProgress.State.STATE_COMPLETE);

            // The post-commit world: a hypothetical surviving source process trying to write would
            // first fail its primary self-check (etcd shows {node-2, 2}, not {node-1, 1}).
            PrimaryRecord pr = etcd.getCurrentPrimary(PRODUCER).orElseThrow();
            assertThat(pr.getNodeId()).isEqualTo("node-2");
            assertThat(pr.getGeneration()).isEqualTo(2L);

            // And a stale "claim primary at gen=2 as node-1" attempt — what a buggy source might do
            // — is rejected by etcd's own CAS: expectedGen=1 fails because etcd is at gen=2.
            assertThat(etcd.tryBecomePrimary(PRODUCER, 1L, 2L, "node-1")).isFalse();
            // Even bumping the expected generation correctly, the source can't take primary back
            // without going through a fresh election (would require expectedGen=2 + newGen=3,
            // which is exactly what a legitimate failover would do — orthogonal to this test).
        }
    }

    // -------------------------------------------------------------------------
    // Test 4: concurrent migration prevention
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("a second Migrate call is rejected with a clear 'already in flight' detail")
    void concurrentMigrationRejected(@TempDir Path tmp) throws Exception {
        InMemoryCoordinationStore etcd = new InMemoryCoordinationStore();
        KeyPair kp = new KeyManager().generateKeyPair();
        int sourcePort = freePort();
        try (OndeNodeServer source = startNode(tmp, "node-1", sourcePort, kp, etcd)) {
            etcd.registerNodeEndpoint("node-1", "127.0.0.1:" + sourcePort);
            etcd.registerNodeEndpoint("node-2", "127.0.0.1:0");
            assertThat(etcd.tryBecomePrimary(PRODUCER, 0, 1, "node-1")).isTrue();
            appendN(source, 5);

            // Pre-acquire the migration lock under a DIFFERENT holder. Now the source's Migrate
            // call must observe the conflict and reject with the canonical detail.
            Optional<String> heldBy =
                    etcd.tryAcquireMigrationLock(
                            PRODUCER, "operator-elsewhere", Duration.ofMinutes(1));
            assertThat(heldBy).isPresent();

            List<MigrationProgress> progress = invokeMigrate(source, null, "node-1", "node-2");
            MigrationProgress last = progress.get(progress.size() - 1);
            assertThat(last.getState()).isEqualTo(MigrationProgress.State.STATE_FAILED);
            assertThat(last.getDetail())
                    .contains("already in flight")
                    .contains("operator-elsewhere");
        }
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static OndeNodeServer startNode(
            Path tmp, String nodeId, int port, KeyPair kp, InMemoryCoordinationStore etcd)
            throws IOException {
        OndeNodeServerConfig config =
                OndeNodeServerConfig.builder()
                        .port(port)
                        .dataDir(tmp.resolve(nodeId))
                        .nodeId(nodeId)
                        .producerId(PRODUCER)
                        .shardId(SHARD)
                        .segmentSize(SEGMENT_SIZE)
                        .keyPair(kp)
                        .tlsEnabled(false)
                        .build();
        return OndeNodeServer.startWithMigration(config, etcd);
    }

    private static EventHash appendN(OndeNodeServer server, int n) throws InterruptedException {
        ManagedChannel ch = channelTo(server.port());
        try {
            OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                    OndeNodeServiceGrpc.newBlockingStub(ch);
            byte[] last = null;
            for (int i = 0; i < n; i++) {
                AppendResponse resp =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setPayload(ByteString.copyFromUtf8("event-" + i))
                                        .build());
                last = resp.getEventHash().toByteArray();
            }
            return new EventHash(last);
        } finally {
            ch.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
        }
    }

    private static List<MigrationProgress> invokeMigrate(
            OndeNodeServer source, OndeNodeServer target, String fromNode, String toNode)
            throws InterruptedException {
        String targetEndpoint =
                target == null ? "127.0.0.1:" + freePortNoThrow() : "127.0.0.1:" + target.port();
        ManagedChannel ch = channelTo(source.port());
        try {
            OndeMigrationServiceGrpc.OndeMigrationServiceBlockingStub stub =
                    OndeMigrationServiceGrpc.newBlockingStub(ch)
                            .withDeadlineAfter(60, TimeUnit.SECONDS);
            MigrationRequest req =
                    MigrationRequest.newBuilder()
                            .setProducerId(PRODUCER)
                            .setSourceNodeId(fromNode)
                            .setTargetNodeId(toNode)
                            .setTargetEndpoint(targetEndpoint)
                            .setTimeoutSeconds(30)
                            .build();
            Iterator<MigrationProgress> iter = stub.migrate(req);
            List<MigrationProgress> all = new ArrayList<>();
            while (iter.hasNext()) {
                all.add(iter.next());
            }
            return all;
        } finally {
            ch.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
        }
    }

    /**
     * Walk every {@code .ondelog} file under {@code stagingRoot} (recursively into {@code
     * migrate-*-XXXX} sub-directories created per-stream) and verify the chain. Returns the head
     * hash on success.
     */
    private static EventHash verifyStagedChain(Path stagingRoot, long expectedCount)
            throws IOException {
        List<Path> segmentFiles = new ArrayList<>();
        try (Stream<Path> walk = Files.walk(stagingRoot)) {
            walk.filter(p -> p.getFileName().toString().endsWith(".ondelog"))
                    .forEach(segmentFiles::add);
        }
        segmentFiles.sort(Comparator.comparing(p -> p.getFileName().toString()));
        List<OndeEvent> events = new ArrayList<>();
        for (Path seg : segmentFiles) {
            try (OndeSegment ondeSeg = new OndeSegment(seg, OndeSegment.DEFAULT_MAX_SIZE)) {
                Iterator<OndeEvent> iter = OndeEventCodec.events(ondeSeg.records());
                while (iter.hasNext()) {
                    events.add(iter.next());
                }
            }
        }
        assertThat(events).hasSize((int) expectedCount);
        ChainVerificationResult result = ChainVerifier.verify(events.iterator(), EventHash.GENESIS);
        assertThat(result).isInstanceOf(ChainVerificationResult.Verified.class);
        return events.get(events.size() - 1).hash();
    }

    private static ManagedChannel channelTo(int port) {
        return NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    private static int freePortNoThrow() {
        try {
            return freePort();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
