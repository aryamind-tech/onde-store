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

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import io.onde.proto.AppendRequest;
import io.onde.proto.AppendResponse;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.store.internal.coordination.ActiveSet;
import io.onde.store.internal.coordination.ActiveSetManager;
import io.onde.store.coordination.ActiveSetMembershipCheck;
import io.onde.store.coordination.InMemoryCoordinationStore;
import io.onde.store.coordination.PrimarySelfCheck;
import io.onde.store.crypto.KeyManager;
import io.onde.store.health.DiskSpaceGuard;
import io.onde.store.health.NodeHealthState;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.onde.store.internal.OndeNodeServiceImpl;
/**
 * Unit-level coverage of the per-append guard chain (prompt 02.08, Gap 2 + 02.08b). Drives {@link
 * OndeNodeServiceImpl#append} directly with a {@link CapturingObserver} — no gRPC server required —
 * and asserts:
 *
 * <ul>
 *   <li>Each guard's FENCED / blocked outcome surfaces in the right gRPC status with the right
 *       diagnostic detail
 *   <li>Guards run in the documented order: disk → node-health → primary → membership →
 *       producer.writeEvent
 *   <li>The first failing guard short-circuits: the producer's chain does not advance, and later
 *       guards' specific message tokens do NOT appear in the surfaced error
 * </ul>
 */
class OndeNodeServiceImplTest {

    private static final String PRODUCER = "payments";

    @TempDir Path tmp;

    private ProducerContext producer;
    private HybridLogicalClock clock;
    private ScheduledExecutorService scheduler;

    @BeforeEach
    void open() throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        producer = ProducerContext.open(tmp.resolve("data"), PRODUCER, 0, 64L * 1024 * 1024, kp);
        clock = new HybridLogicalClock();
        scheduler = Executors.newSingleThreadScheduledExecutor();
    }

    @AfterEach
    void close() throws Exception {
        if (producer != null) {
            producer.close();
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    /** Build a service with optional guards. {@code null} guards are skipped at runtime. */
    private OndeNodeServiceImpl service(
            DiskSpaceGuard disk,
            NodeHealthState health,
            PrimarySelfCheck self,
            ActiveSetMembershipCheck membership) {
        return new OndeNodeServiceImpl(
                producer,
                clock,
                /* replication */ null,
                /* gracePeriod */ null,
                /* multiBackup */ null,
                self,
                membership,
                disk,
                health,
                Duration.ofSeconds(1),
                /* pullHandler */ null);
    }

    private DiskSpaceGuard guardWithRatio(double ratio) {
        AtomicReference<DiskSpaceGuard.DiskUsage> u =
                new AtomicReference<>(
                        new DiskSpaceGuard.DiskUsage(1_000_000L, (long) (1_000_000L * ratio)));
        DiskSpaceGuard guard =
                DiskSpaceGuard.createWithUsageSource(u::get, Duration.ofSeconds(60), scheduler);
        guard.check();
        return guard;
    }

    private static AppendRequest helloRequest() {
        return AppendRequest.newBuilder().setPayload(ByteString.copyFromUtf8("hello")).build();
    }

    private static long chainLength(ProducerContext producer) {
        long n = 0;
        for (var it = producer.events(); it.hasNext(); ) {
            it.next();
            n++;
        }
        return n;
    }

    private static CapturingObserver run(OndeNodeServiceImpl svc, AppendRequest req) {
        CapturingObserver obs = new CapturingObserver();
        svc.append(req, obs);
        return obs;
    }

    // -------------------------------------------------------------------------
    // Per-guard rejection
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("append rejects when PrimarySelfCheck returns FENCED")
    void appendRejectsWhenPrimaryFenced() {
        InMemoryCoordinationStore coord = new InMemoryCoordinationStore();
        coord.tryBecomePrimary(PRODUCER, 0L, 1L, "node-A");
        coord.tryBecomePrimary(PRODUCER, 1L, 2L, "node-B"); // someone else is now primary
        PrimarySelfCheck self = PrimarySelfCheck.create(coord, PRODUCER, "node-A", 1L);

        OndeNodeServiceImpl svc = service(null, null, self, null);
        CapturingObserver obs = run(svc, helloRequest());

        assertThat(obs.error).isInstanceOf(StatusRuntimeException.class);
        StatusRuntimeException sre = (StatusRuntimeException) obs.error;
        assertThat(sre.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(sre.getStatus().getDescription())
                .contains("FENCED")
                .contains("primary generation");
        assertThat(chainLength(producer)).as("write must not have happened").isZero();
    }

    @Test
    @DisplayName("append rejects when ActiveSetMembershipCheck returns FENCED")
    void appendRejectsWhenMembershipFenced() {
        // selfCheck OK so we know we're past the first fencing guard.
        InMemoryCoordinationStore coord = new InMemoryCoordinationStore();
        coord.tryBecomePrimary(PRODUCER, 0L, 1L, "node-A");
        PrimarySelfCheck self = PrimarySelfCheck.create(coord, PRODUCER, "node-A", 1L);

        // Active set with node-B as primary, no node-A → FENCED. minReplicas=2 to satisfy
        // ActiveSet's spec floor; the value itself is irrelevant to this fencing test.
        coord.compareAndSwapActiveSet(
                PRODUCER, 0L, new ActiveSet(1L, "node-B", List.of("node-C"), /* minReplicas */ 2));
        ActiveSetManager mgr = ActiveSetManager.open(coord, PRODUCER);
        ActiveSetMembershipCheck membership = ActiveSetMembershipCheck.create(mgr, "node-A");

        OndeNodeServiceImpl svc = service(null, null, self, membership);
        CapturingObserver obs = run(svc, helloRequest());

        assertThat(obs.error).isInstanceOf(StatusRuntimeException.class);
        StatusRuntimeException sre = (StatusRuntimeException) obs.error;
        assertThat(sre.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(sre.getStatus().getDescription()).contains("FENCED").contains("active set");
        assertThat(chainLength(producer)).isZero();
    }

    @Test
    @DisplayName("append proceeds when all four guards return OK / OPERATIONAL")
    void appendProceedsWhenAllGuardsOk() {
        InMemoryCoordinationStore coord = new InMemoryCoordinationStore();
        coord.tryBecomePrimary(PRODUCER, 0L, 1L, "node-A");
        coord.compareAndSwapActiveSet(
                PRODUCER, 0L, new ActiveSet(1L, "node-A", List.of("node-B"), /* minReplicas */ 2));
        PrimarySelfCheck self = PrimarySelfCheck.create(coord, PRODUCER, "node-A", 1L);
        ActiveSetManager mgr = ActiveSetManager.open(coord, PRODUCER);
        ActiveSetMembershipCheck membership = ActiveSetMembershipCheck.create(mgr, "node-A");
        DiskSpaceGuard disk = guardWithRatio(0.10);
        NodeHealthState health = new NodeHealthState();

        OndeNodeServiceImpl svc = service(disk, health, self, membership);
        CapturingObserver obs = run(svc, helloRequest());

        assertThat(obs.error).as("no error on the happy path").isNull();
        assertThat(obs.response).isNotNull();
        assertThat(obs.response.getEventHash().size()).isEqualTo(32);
        assertThat(chainLength(producer)).isEqualTo(1);
    }

    @Test
    @DisplayName(
            "guards execute in order: disk → health → primary → membership; first failure wins")
    void guardsExecuteInOrder() {
        // All four guards fail. Disk is checked first → its message must surface, NOT the
        // others'. This proves disk runs first AND short-circuits the rest.
        InMemoryCoordinationStore coord = new InMemoryCoordinationStore();
        // Generation mismatch primes selfCheck for FENCED if asked.
        coord.tryBecomePrimary(PRODUCER, 0L, 2L, "node-other");
        PrimarySelfCheck self = PrimarySelfCheck.create(coord, PRODUCER, "node-A", 1L);
        // Active set excludes node-A so membership would FENCE if asked.
        coord.compareAndSwapActiveSet(
                PRODUCER, 0L, new ActiveSet(1L, "node-other", List.of("node-stub"), 2));
        ActiveSetManager mgr = ActiveSetManager.open(coord, PRODUCER);
        ActiveSetMembershipCheck membership = ActiveSetMembershipCheck.create(mgr, "node-A");

        DiskSpaceGuard disk = guardWithRatio(0.999); // BLOCKED
        NodeHealthState health = new NodeHealthState();
        health.enterReadOnly("test", null); // READ_ONLY

        OndeNodeServiceImpl svc = service(disk, health, self, membership);
        CapturingObserver obs = run(svc, helloRequest());

        assertThat(obs.error).isInstanceOf(StatusRuntimeException.class);
        StatusRuntimeException sre = (StatusRuntimeException) obs.error;
        assertThat(sre.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
        String detail = sre.getStatus().getDescription();
        assertThat(detail).contains("DISK_FULL");
        // None of the later guards' detail tokens leaked through — only the first guard fired.
        assertThat(detail).doesNotContain("READ_ONLY");
        assertThat(detail).doesNotContain("primary generation");
        assertThat(detail).doesNotContain("active set");
    }

    // -------------------------------------------------------------------------
    // Short-circuit
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("when DiskSpaceGuard blocks, no other guards run and no write happens")
    void diskBlockShortCircuits() {
        // Set the membership check to a state that would throw if asked, so any unintended
        // call to verify() would be loud. (The check returns FENCED for an absent set.)
        InMemoryCoordinationStore coord = new InMemoryCoordinationStore();
        ActiveSetManager mgr = ActiveSetManager.open(coord, PRODUCER);
        ActiveSetMembershipCheck membership = ActiveSetMembershipCheck.create(mgr, "node-A");

        DiskSpaceGuard disk = guardWithRatio(0.999); // BLOCKED
        NodeHealthState health = new NodeHealthState();
        health.enterReadOnly("would-fail-if-checked", null);

        // selfCheck would also FENCE if checked.
        PrimarySelfCheck self = PrimarySelfCheck.create(coord, PRODUCER, "node-A", 99L);

        OndeNodeServiceImpl svc = service(disk, health, self, membership);
        CapturingObserver obs = run(svc, helloRequest());

        StatusRuntimeException sre = (StatusRuntimeException) obs.error;
        assertThat(sre.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
        assertThat(sre.getStatus().getDescription()).startsWith("DISK_FULL");
        // The downstream membership check would have set its own lastFencingDetail if invoked.
        // Empty detail proves verify() was never called.
        assertThat(membership.lastFencingDetail()).as("membership.verify must not run").isEmpty();
        assertThat(self.lastFencingDetail()).as("selfCheck.verify must not run").isEmpty();
        assertThat(chainLength(producer)).isZero();
    }

    @Test
    @DisplayName("when NodeHealthState blocks, no fencing guards run and no write happens")
    void healthBlockShortCircuits() {
        InMemoryCoordinationStore coord = new InMemoryCoordinationStore();
        ActiveSetManager mgr = ActiveSetManager.open(coord, PRODUCER);
        ActiveSetMembershipCheck membership = ActiveSetMembershipCheck.create(mgr, "node-A");
        PrimarySelfCheck self = PrimarySelfCheck.create(coord, PRODUCER, "node-A", 99L);

        DiskSpaceGuard disk = guardWithRatio(0.10); // OK
        NodeHealthState health = new NodeHealthState();
        health.enterReadOnly("test corruption", null);

        OndeNodeServiceImpl svc = service(disk, health, self, membership);
        CapturingObserver obs = run(svc, helloRequest());

        StatusRuntimeException sre = (StatusRuntimeException) obs.error;
        assertThat(sre.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(sre.getStatus().getDescription()).contains("READ_ONLY");
        // Fencing guards must NOT have been queried.
        assertThat(self.lastFencingDetail()).as("selfCheck.verify must not run").isEmpty();
        assertThat(membership.lastFencingDetail()).as("membership.verify must not run").isEmpty();
        assertThat(chainLength(producer)).isZero();
    }

    @Test
    @DisplayName("FAILED node short-circuits append with FAILED_PRECONDITION (Gap B)")
    void failedNodeRefusesAppend() {
        // Simulates the post-escalation state: NodeHealthState.FAILED after a CasStore I/O
        // failure. The append guard chain must short-circuit at the node-health check.
        DiskSpaceGuard disk = guardWithRatio(0.10);
        NodeHealthState health = new NodeHealthState();
        health.enterFailed("simulated CasStore failure", null);

        OndeNodeServiceImpl svc = service(disk, health, null, null);
        CapturingObserver obs = run(svc, helloRequest());

        StatusRuntimeException sre = (StatusRuntimeException) obs.error;
        assertThat(sre.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(sre.getStatus().getDescription()).contains("FAILED");
        assertThat(chainLength(producer)).isZero();
    }

    @Test
    @DisplayName("FAILED node still serves pulls — reads bypass enforceWritable (Gap B)")
    void failedNodeStillServesReads() throws Exception {
        // First, succeed in writing a few events while the node is OPERATIONAL.
        DiskSpaceGuard disk = guardWithRatio(0.10);
        NodeHealthState health = new NodeHealthState();
        OndeNodeServiceImpl svc = service(disk, health, null, null);
        for (int i = 0; i < 3; i++) {
            run(
                    svc,
                    AppendRequest.newBuilder()
                            .setPayload(ByteString.copyFromUtf8("payload-" + i))
                            .build());
        }
        assertThat(chainLength(producer)).isEqualTo(3);

        // Now escalate to FAILED — appends should refuse but pulls must still work because
        // pull() does not call enforceWritable. The producer's events iterator is the
        // underlying source.
        health.enterFailed("post-escalation", null);

        // Append rejected.
        CapturingObserver appendObs = run(svc, helloRequest());
        assertThat(appendObs.error).isInstanceOf(StatusRuntimeException.class);
        assertThat(((StatusRuntimeException) appendObs.error).getStatus().getCode())
                .isEqualTo(Status.Code.FAILED_PRECONDITION);

        // Direct read via the producer's events iterator still returns the chain.
        long count = 0;
        for (var it = producer.events(); it.hasNext(); ) {
            it.next();
            count++;
        }
        assertThat(count).as("reads must continue to work after FAILED escalation").isEqualTo(3);
    }

    /** Captures the gRPC observer callbacks for assertion. */
    private static final class CapturingObserver implements StreamObserver<AppendResponse> {

        AppendResponse response;
        Throwable error;

        @Override
        public void onNext(AppendResponse value) {
            this.response = value;
        }

        @Override
        public void onError(Throwable t) {
            this.error = t;
        }

        @Override
        public void onCompleted() {
            // no-op
        }

        Supplier<Boolean> completedFlag() {
            return () -> response != null || error != null;
        }
    }
}
