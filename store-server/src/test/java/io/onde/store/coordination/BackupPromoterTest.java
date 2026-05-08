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

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.onde.proto.coordination.PrimaryRecord;
import io.onde.store.internal.detection.PhiAccrualDetector;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

import io.onde.store.internal.coordination.BackupPromoter;
import io.onde.store.internal.coordination.EtcdUnavailableException;
class BackupPromoterTest {

    private static final String PRODUCER = "payments";

    private static PhiAccrualDetector detectorWithHealthyWindow(AtomicLong nowMs) {
        PhiAccrualDetector det =
                new PhiAccrualDetector(
                        100,
                        Duration.ofMillis(50),
                        PhiAccrualDetector.TimeSource.fromMillisCounter(nowMs));
        for (int i = 0; i < 100; i++) {
            nowMs.addAndGet(100);
            det.recordHeartbeat();
        }
        return det;
    }

    @Test
    void promotesViaCasWhenPhiCrossesThreshold() throws Exception {
        AtomicLong nowMs = new AtomicLong(0);
        PhiAccrualDetector det = detectorWithHealthyWindow(nowMs);
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        // Existing primary at generation 1.
        store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-primary");

        AtomicReference<Long> promotedGen = new AtomicReference<>();
        try (BackupPromoter promoter =
                BackupPromoter.builder()
                        .coordinator(store)
                        .detector(det)
                        .producerId(PRODUCER)
                        .thisNodeId("node-backup")
                        .expectedPredecessor("node-primary")
                        .pollInterval(Duration.ofMillis(50))
                        .onPromoted((p, gen) -> promotedGen.set(gen))
                        .build()) {
            promoter.start();

            // Drive phi up — 2s of silence on a 100ms heartbeat.
            nowMs.addAndGet(2_000);
            assertThat(det.phi()).isGreaterThan(PhiAccrualDetector.DEFAULT_THRESHOLD);

            long deadline = System.currentTimeMillis() + 2_000L;
            while (!promoter.isPromoted() && System.currentTimeMillis() < deadline) {
                Thread.sleep(25);
            }
            assertThat(promoter.isPromoted()).isTrue();
            assertThat(promotedGen.get()).isEqualTo(2L);

            PrimaryRecord rec = store.getCurrentPrimary(PRODUCER).orElseThrow();
            assertThat(rec.getNodeId()).isEqualTo("node-backup");
            assertThat(rec.getGeneration()).isEqualTo(2L);
        }
    }

    @Test
    void doesNotPromoteWhenPhiStaysBelowThreshold() throws Exception {
        AtomicLong nowMs = new AtomicLong(0);
        PhiAccrualDetector det = detectorWithHealthyWindow(nowMs);
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-primary");

        try (BackupPromoter promoter =
                BackupPromoter.builder()
                        .coordinator(store)
                        .detector(det)
                        .producerId(PRODUCER)
                        .thisNodeId("node-backup")
                        .expectedPredecessor("node-primary")
                        .pollInterval(Duration.ofMillis(25))
                        .build()) {
            promoter.start();
            // Keep recording heartbeats so phi stays small.
            for (int i = 0; i < 20; i++) {
                nowMs.addAndGet(100);
                det.recordHeartbeat();
                Thread.sleep(30);
            }
            assertThat(promoter.isPromoted()).isFalse();
            // Generation should still be 1 — primary unchanged.
            assertThat(store.getCurrentPrimary(PRODUCER).orElseThrow().getGeneration())
                    .isEqualTo(1L);
        }
    }

    @Test
    void retriesWhenEtcdIsTransientlyUnavailable() throws Exception {
        AtomicLong nowMs = new AtomicLong(0);
        PhiAccrualDetector det = detectorWithHealthyWindow(nowMs);
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-primary");
        store.setUnavailable(true);

        try (BackupPromoter promoter =
                BackupPromoter.builder()
                        .coordinator(store)
                        .detector(det)
                        .producerId(PRODUCER)
                        .thisNodeId("node-backup")
                        .expectedPredecessor("node-primary")
                        .pollInterval(Duration.ofMillis(50))
                        .build()) {
            promoter.start();
            // Phi crosses threshold while etcd is unreachable — promoter must NOT crash.
            nowMs.addAndGet(2_000);
            Thread.sleep(300);
            assertThat(promoter.isPromoted()).isFalse();

            // etcd recovers — promoter retries on the next tick and succeeds.
            store.setUnavailable(false);
            long deadline = System.currentTimeMillis() + 2_000L;
            while (!promoter.isPromoted() && System.currentTimeMillis() < deadline) {
                Thread.sleep(25);
            }
            assertThat(promoter.isPromoted()).isTrue();
            assertThat(store.getCurrentPrimary(PRODUCER).orElseThrow().getNodeId())
                    .isEqualTo("node-backup");
        }
    }

    @Test
    void losingTheCasRaceLeavesUsAsBackup() throws Exception {
        // Race scenario: between the promoter's read of generation=1 and its CAS write,
        // another node sneaks in and bumps the generation to 2. Our promoter's CAS now
        // expects gen=1 — so it fails. Per the spec anti-pattern "losing side always
        // yields", the promoter must stop and we must remain a backup.
        AtomicLong nowMs = new AtomicLong(0);
        PhiAccrualDetector det = detectorWithHealthyWindow(nowMs);
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-primary");

        // Wrap the store so we can interpose between read and CAS.
        CoordinationStore racingStore =
                new CoordinationStore() {
                    @Override
                    public boolean tryBecomePrimary(
                            String producerId,
                            long expectedGeneration,
                            long newGeneration,
                            String thisNodeId) {
                        // Sneak a third-party promotion in just before our CAS commits.
                        store.tryBecomePrimary(producerId, 1L, 2L, "node-other-backup");
                        return store.tryBecomePrimary(
                                producerId, expectedGeneration, newGeneration, thisNodeId);
                    }

                    @Override
                    public java.util.Optional<PrimaryRecord> getCurrentPrimary(String producerId) {
                        return store.getCurrentPrimary(producerId);
                    }
                };

        try (BackupPromoter promoter =
                BackupPromoter.builder()
                        .coordinator(racingStore)
                        .detector(det)
                        .producerId(PRODUCER)
                        .thisNodeId("node-backup")
                        .expectedPredecessor("node-primary")
                        .pollInterval(Duration.ofMillis(50))
                        .build()) {
            promoter.start();
            nowMs.addAndGet(2_000);
            // Wait long enough for the promoter to attempt CAS and lose the race.
            Thread.sleep(300);

            assertThat(promoter.isPromoted())
                    .as("losing side must NOT mark itself promoted")
                    .isFalse();
            assertThat(store.getCurrentPrimary(PRODUCER).orElseThrow().getNodeId())
                    .as("the third party that beat us to the CAS keeps primary role")
                    .isEqualTo("node-other-backup");
        }
    }

    @Test
    void promoterRetryCounterIncrements() throws Exception {
        // Drive phi above threshold while etcd is unavailable — every poll tick that catches
        // EtcdUnavailableException must bump the counter (prompt 02.10, Gap C).
        AtomicLong nowMs = new AtomicLong(0);
        PhiAccrualDetector det = detectorWithHealthyWindow(nowMs);
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-primary");
        store.setUnavailable(true);

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try (BackupPromoter promoter =
                BackupPromoter.builder()
                        .coordinator(store)
                        .detector(det)
                        .producerId(PRODUCER)
                        .thisNodeId("node-backup")
                        .expectedPredecessor("node-primary")
                        .pollInterval(Duration.ofMillis(50))
                        .build()) {
            promoter.registerMetrics(registry);
            promoter.start();
            // Cross phi threshold while etcd is unreachable.
            nowMs.addAndGet(2_000);
            // Wait for several poll ticks to fire so retry counter accumulates.
            long deadline = System.currentTimeMillis() + 2_000L;
            while (promoter.etcdUnavailableRetryCount() < 3
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(25);
            }
            assertThat(promoter.etcdUnavailableRetryCount())
                    .as("each unavailable poll tick should bump the counter")
                    .isGreaterThanOrEqualTo(3);

            Gauge gauge =
                    registry.find("onde.coordination.promoter.etcd_unavailable_retries").gauge();
            assertThat(gauge).isNotNull();
            assertThat(gauge.value()).isEqualTo((double) promoter.etcdUnavailableRetryCount());
        }
    }

    // -------------------------------------------------------------------------
    // Prompt 02.10c — chain-promotion guard
    // -------------------------------------------------------------------------

    @Test
    void chainPromotionIsRefusedWhenPredecessorAlreadyReplaced() throws Exception {
        // Setup: another backup has already won the failover; etcd primary record now points at
        // that other backup, not the predecessor we were watching. Our promoter must refuse.
        AtomicLong nowMs = new AtomicLong(0);
        PhiAccrualDetector det = detectorWithHealthyWindow(nowMs);
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-primary");
        // Simulate "node-other-backup beat us to the CAS": etcd is already at gen=2 with a
        // different primary by the time our promoter polls.
        store.tryBecomePrimary(PRODUCER, 1L, 2L, "node-other-backup");

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try (BackupPromoter promoter =
                BackupPromoter.builder()
                        .coordinator(store)
                        .detector(det)
                        .producerId(PRODUCER)
                        .thisNodeId("node-backup")
                        .expectedPredecessor("node-primary")
                        .pollInterval(Duration.ofMillis(25))
                        .build()) {
            promoter.registerMetrics(registry);
            promoter.start();
            // Drive phi above threshold so tryPromote() actually fires.
            nowMs.addAndGet(2_000);

            long deadline = System.currentTimeMillis() + 2_000L;
            while (promoter.chainPromotionRefusedCount() < 1
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(25);
            }

            assertThat(promoter.chainPromotionRefusedCount())
                    .as("chain-promotion refusal must increment the counter")
                    .isEqualTo(1L);
            assertThat(promoter.isPromoted())
                    .as("must NOT promote when predecessor already replaced")
                    .isFalse();
            assertThat(promoter.isStopped())
                    .as("refusal stops the promoter so it doesn't keep firing every tick")
                    .isTrue();
            assertThat(store.getCurrentPrimary(PRODUCER).orElseThrow().getNodeId())
                    .as("etcd record must remain the genuine winner — we did not overwrite")
                    .isEqualTo("node-other-backup");

            Gauge gauge =
                    registry.find("onde.coordination.promoter.chain_promotion_refused").gauge();
            assertThat(gauge).as("metric must be registered").isNotNull();
            assertThat(gauge.value()).isEqualTo((double) promoter.chainPromotionRefusedCount());
        }
    }

    @Test
    void normalPromotionStillWorksWhenPredecessorMatches() throws Exception {
        // Standard failover: etcd primary still equals our expectedPredecessor, our phi has
        // crossed threshold, no other backup beat us. Promotion must succeed exactly as before.
        AtomicLong nowMs = new AtomicLong(0);
        PhiAccrualDetector det = detectorWithHealthyWindow(nowMs);
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-primary");

        try (BackupPromoter promoter =
                BackupPromoter.builder()
                        .coordinator(store)
                        .detector(det)
                        .producerId(PRODUCER)
                        .thisNodeId("node-backup")
                        .expectedPredecessor("node-primary")
                        .pollInterval(Duration.ofMillis(25))
                        .build()) {
            promoter.start();
            nowMs.addAndGet(2_000);

            long deadline = System.currentTimeMillis() + 2_000L;
            while (!promoter.isPromoted() && System.currentTimeMillis() < deadline) {
                Thread.sleep(25);
            }
            assertThat(promoter.isPromoted()).isTrue();
            assertThat(promoter.chainPromotionRefusedCount())
                    .as("no refusal should occur when predecessor matches")
                    .isZero();

            PrimaryRecord rec = store.getCurrentPrimary(PRODUCER).orElseThrow();
            assertThat(rec.getNodeId()).isEqualTo("node-backup");
            assertThat(rec.getGeneration()).isEqualTo(2L);
        }
    }

    @Test
    void bootstrapPromotionWorksWithNullPredecessor() throws Exception {
        // No primary exists yet (fresh cluster). Builder explicitly accepts null predecessor for
        // this case — the chain-promotion check is skipped and the original CAS path runs.
        AtomicLong nowMs = new AtomicLong(0);
        PhiAccrualDetector det = detectorWithHealthyWindow(nowMs);
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        // Note: NO tryBecomePrimary call — etcd has no primary record at all.

        try (BackupPromoter promoter =
                BackupPromoter.builder()
                        .coordinator(store)
                        .detector(det)
                        .producerId(PRODUCER)
                        .thisNodeId("node-backup")
                        .expectedPredecessor(null)
                        .pollInterval(Duration.ofMillis(25))
                        .build()) {
            promoter.start();
            nowMs.addAndGet(2_000);

            long deadline = System.currentTimeMillis() + 2_000L;
            while (!promoter.isPromoted() && System.currentTimeMillis() < deadline) {
                Thread.sleep(25);
            }
            assertThat(promoter.isPromoted()).isTrue();
            assertThat(promoter.chainPromotionRefusedCount()).isZero();
            PrimaryRecord rec = store.getCurrentPrimary(PRODUCER).orElseThrow();
            assertThat(rec.getNodeId()).isEqualTo("node-backup");
            assertThat(rec.getGeneration()).isEqualTo(1L);
        }
    }

    @Test
    void racingBackupsOnlyOnePromotes() throws Exception {
        // Two backups race for the same predecessor. The one that polls first wins via etcd CAS;
        // the one that polls second sees the new primary record (different from its
        // expectedPredecessor) and refuses. Exactly one promoter ends up promoted; the other is
        // stopped with chainPromotionRefused == 1. Driven sequentially by separate poll cadences
        // so the chain-promotion path (rather than the legacy CAS-loser path) is the one
        // exercised — that's what this test is here to prove.
        AtomicLong nowA = new AtomicLong(0);
        AtomicLong nowB = new AtomicLong(0);
        PhiAccrualDetector detA = detectorWithHealthyWindow(nowA);
        PhiAccrualDetector detB = detectorWithHealthyWindow(nowB);
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-primary");

        try (BackupPromoter winner =
                        BackupPromoter.builder()
                                .coordinator(store)
                                .detector(detA)
                                .producerId(PRODUCER)
                                .thisNodeId("node-2")
                                .expectedPredecessor("node-primary")
                                .pollInterval(Duration.ofMillis(25))
                                .build();
                BackupPromoter loser =
                        BackupPromoter.builder()
                                .coordinator(store)
                                .detector(detB)
                                .producerId(PRODUCER)
                                .thisNodeId("node-3")
                                .expectedPredecessor("node-primary")
                                // Loser starts polling after winner has had a head start so the
                                // chain-promotion path (not the CAS-loser path) is what stops it.
                                .pollInterval(Duration.ofMillis(25))
                                .build()) {
            winner.start();
            // Trip winner's phi first; let it complete promotion before the loser even tries.
            nowA.addAndGet(2_000);
            long winDeadline = System.currentTimeMillis() + 2_000L;
            while (!winner.isPromoted() && System.currentTimeMillis() < winDeadline) {
                Thread.sleep(10);
            }
            assertThat(winner.isPromoted()).isTrue();

            // Now the loser starts and trips its phi — etcd already shows winner as primary, so
            // chain-promotion guard must fire on its first effective poll.
            loser.start();
            nowB.addAndGet(2_000);
            long refDeadline = System.currentTimeMillis() + 2_000L;
            while (loser.chainPromotionRefusedCount() < 1
                    && System.currentTimeMillis() < refDeadline) {
                Thread.sleep(10);
            }

            int promotedCount = (winner.isPromoted() ? 1 : 0) + (loser.isPromoted() ? 1 : 0);
            assertThat(promotedCount).as("exactly one promoter must promote").isEqualTo(1);
            assertThat(loser.isPromoted()).isFalse();
            assertThat(loser.isStopped()).isTrue();
            assertThat(loser.chainPromotionRefusedCount())
                    .as("the loser must observe one chain-promotion refusal")
                    .isEqualTo(1L);

            PrimaryRecord rec = store.getCurrentPrimary(PRODUCER).orElseThrow();
            assertThat(rec.getNodeId())
                    .as("etcd primary must equal the winning promoter's nodeId")
                    .isEqualTo("node-2");
        }
    }

    @Test
    void buildFailsWhenExpectedPredecessorOmitted() {
        // The Builder MUST force callers to make an explicit decision about predecessor pinning.
        // A silent default would re-open the chain-promotion hole the moment somebody added a
        // new call site and forgot to set it.
        AtomicLong nowMs = new AtomicLong(0);
        PhiAccrualDetector det = detectorWithHealthyWindow(nowMs);
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () ->
                                BackupPromoter.builder()
                                        .coordinator(store)
                                        .detector(det)
                                        .producerId(PRODUCER)
                                        .thisNodeId("node-backup")
                                        .pollInterval(Duration.ofMillis(50))
                                        .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("expectedPredecessor");
    }
}
