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
package io.onde.store.sharding;

import static org.assertj.core.api.Assertions.assertThat;

import io.onde.store.internal.sharding.EwmaRateMonitor;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class EwmaRateMonitorTest {

    @Test
    @DisplayName("rate climbs toward observed instant rate over the configured window")
    void rateConverges() {
        AtomicLong now = new AtomicLong(0L);
        EwmaRateMonitor m = new EwmaRateMonitor(Duration.ofSeconds(1), now::get);

        // Drive 1000 writes/sec for ~3 windows.
        for (int sec = 0; sec < 3; sec++) {
            for (int i = 0; i < 1000; i++) {
                m.recordWrite();
            }
            now.addAndGet(Duration.ofSeconds(1).toNanos());
        }
        // After 3 windows the EWMA is well within 5% of the steady-state input.
        assertThat(m.currentRatePerSec()).isBetween(950.0, 1050.0);
    }

    @Test
    @DisplayName("rate decays toward zero when writes stop")
    void rateDecays() {
        AtomicLong now = new AtomicLong(0L);
        EwmaRateMonitor m = new EwmaRateMonitor(Duration.ofMillis(200), now::get);

        // Burst.
        for (int i = 0; i < 1000; i++) {
            m.recordWrite();
        }
        now.addAndGet(Duration.ofMillis(100).toNanos());
        double peak = m.currentRatePerSec();
        assertThat(peak).isPositive();

        // Five windows of silence — rate should drop near zero.
        for (int i = 0; i < 5; i++) {
            now.addAndGet(Duration.ofMillis(200).toNanos());
            m.currentRatePerSec();
        }
        assertThat(m.currentRatePerSec()).isLessThan(peak * 0.05);
    }

    @Test
    @DisplayName("reset wipes state — rate goes to zero, counters cleared")
    void resetClears() {
        AtomicLong now = new AtomicLong(0L);
        EwmaRateMonitor m = new EwmaRateMonitor(Duration.ofMillis(100), now::get);
        for (int i = 0; i < 100; i++) {
            m.recordWrite();
        }
        now.addAndGet(Duration.ofMillis(100).toNanos());
        assertThat(m.currentRatePerSec()).isGreaterThan(0.0);
        m.reset();
        assertThat(m.currentRatePerSec()).isZero();
    }

    @Test
    @DisplayName("sub-millisecond elapsed time is folded into the next tick — no degenerate alpha")
    void subMillisDoesNotTick() {
        AtomicLong now = new AtomicLong(0L);
        EwmaRateMonitor m = new EwmaRateMonitor(Duration.ofSeconds(1), now::get);
        for (int i = 0; i < 100; i++) {
            m.recordWrite();
            // Advance the clock by 100ns per call — total 10 µs across the loop, well under
            // MIN_TICK_NANOS (1 ms). No decay step should fire.
            now.addAndGet(100L);
        }
        // Without a decay step, rate is still 0.
        assertThat(m.currentRatePerSec()).isZero();

        now.addAndGet(Duration.ofSeconds(1).toNanos());
        assertThat(m.currentRatePerSec()).isPositive();
    }
}
