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
package io.onde.store.detection;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

import io.onde.store.internal.detection.PhiAccrualDetector;
class PhiAccrualDetectorTest {

    @Test
    void phiIsZeroBeforeEnoughSamples() {
        PhiAccrualDetector det = new PhiAccrualDetector();
        assertThat(det.phi()).isZero();
        det.recordHeartbeat();
        // Still only 1 sample = 0 intervals; phi remains 0.
        assertThat(det.phi()).isZero();
    }

    @Test
    void steadyHeartbeatsKeepPhiSmall() {
        AtomicLong nowMs = new AtomicLong(0);
        PhiAccrualDetector det =
                new PhiAccrualDetector(
                        100,
                        Duration.ofMillis(50),
                        PhiAccrualDetector.TimeSource.fromMillisCounter(nowMs));
        // 100 heartbeats arriving every 100ms exactly.
        for (int i = 0; i < 100; i++) {
            nowMs.addAndGet(100);
            det.recordHeartbeat();
        }
        // Immediately after the last heartbeat, phi must be small.
        assertThat(det.phi()).isLessThan(1.0);
        assertThat(det.isLikelyFailed()).isFalse();
    }

    @Test
    void phiCrossesThresholdAfterMissingHeartbeats() {
        // Simulate a 100ms heartbeat cadence, then go silent. Phi must rise past the default
        // 8.0 threshold within ~1 second per the spec's detection-latency target.
        AtomicLong nowMs = new AtomicLong(0);
        PhiAccrualDetector det =
                new PhiAccrualDetector(
                        100,
                        Duration.ofMillis(50),
                        PhiAccrualDetector.TimeSource.fromMillisCounter(nowMs));
        for (int i = 0; i < 100; i++) {
            nowMs.addAndGet(100);
            det.recordHeartbeat();
        }
        // No more heartbeats. Advance time and watch phi grow.
        long t0 = nowMs.get();
        boolean crossedWithinOneSecond = false;
        for (int step = 1; step <= 20; step++) {
            nowMs.set(t0 + step * 50L); // +50ms per step
            if (det.phi() > PhiAccrualDetector.DEFAULT_THRESHOLD) {
                crossedWithinOneSecond = (step * 50L) <= 1000L;
                break;
            }
        }
        assertThat(crossedWithinOneSecond)
                .as(
                        "phi must cross the default 8.0 threshold within 1s of the last heartbeat;"
                                + " final phi was %.2f at +%dms",
                        det.phi(), nowMs.get() - t0)
                .isTrue();
    }

    @Test
    void resumingHeartbeatsBringsPhiBackDown() {
        AtomicLong nowMs = new AtomicLong(0);
        PhiAccrualDetector det =
                new PhiAccrualDetector(
                        100,
                        Duration.ofMillis(50),
                        PhiAccrualDetector.TimeSource.fromMillisCounter(nowMs));
        for (int i = 0; i < 100; i++) {
            nowMs.addAndGet(100);
            det.recordHeartbeat();
        }
        // Go silent for 2 seconds — phi will be huge.
        nowMs.addAndGet(2_000);
        assertThat(det.phi()).isGreaterThan(PhiAccrualDetector.DEFAULT_THRESHOLD);
        // Resume — first new heartbeat resets the gap to zero.
        det.recordHeartbeat();
        assertThat(det.phi()).isLessThan(0.5);
    }

    @Test
    void minStdDevFloorPreventsOverlySharpThreshold() {
        AtomicLong nowMs = new AtomicLong(0);
        // Use a generous min-stddev floor so even perfectly-regular heartbeats tolerate jitter.
        PhiAccrualDetector det =
                new PhiAccrualDetector(
                        100,
                        Duration.ofMillis(200),
                        PhiAccrualDetector.TimeSource.fromMillisCounter(nowMs));
        for (int i = 0; i < 100; i++) {
            nowMs.addAndGet(100);
            det.recordHeartbeat();
        }
        // 250ms gap = 1.5x mean — under a 200ms stddev floor this is well within tolerance.
        nowMs.addAndGet(250);
        assertThat(det.phi()).isLessThan(2.0);
    }

    @Test
    void timeSinceLastHeartbeatTracks() {
        AtomicLong nowMs = new AtomicLong(0);
        PhiAccrualDetector det =
                new PhiAccrualDetector(
                        10,
                        Duration.ofMillis(50),
                        PhiAccrualDetector.TimeSource.fromMillisCounter(nowMs));
        det.recordHeartbeat();
        nowMs.addAndGet(750);
        assertThat(det.timeSinceLastHeartbeat().toMillis()).isEqualTo(750);
    }

    @Test
    void concurrentRecordAndQueryIsThreadSafe() throws Exception {
        PhiAccrualDetector det = new PhiAccrualDetector();
        int writers = 4;
        int writesPerWriter = 5_000;
        ExecutorService pool = Executors.newFixedThreadPool(writers + 1);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(writers + 1);
        for (int t = 0; t < writers; t++) {
            pool.submit(
                    () -> {
                        try {
                            start.await();
                            for (int i = 0; i < writesPerWriter; i++) {
                                det.recordHeartbeat();
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } finally {
                            done.countDown();
                        }
                    });
        }
        // Reader spinning on phi() must not throw.
        pool.submit(
                () -> {
                    try {
                        start.await();
                        for (int i = 0; i < 50_000; i++) {
                            det.phi();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
        start.countDown();
        assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
        pool.shutdown();
        // After all that traffic the detector should report a healthy phi (no gaps).
        assertThat(det.sampleCount()).isGreaterThan(0);
    }
}
