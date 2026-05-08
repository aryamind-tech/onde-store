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
package io.onde.store.health;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class DiskSpaceGuardTest {

    private static DiskSpaceGuard.DiskUsage usage(double ratio) {
        long total = 1_000_000L;
        long used = (long) (total * ratio);
        return new DiskSpaceGuard.DiskUsage(total, used);
    }

    @Test
    void belowWarningThresholdStaysOk() {
        AtomicReference<DiskSpaceGuard.DiskUsage> u = new AtomicReference<>(usage(0.50));
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        try (DiskSpaceGuard guard =
                DiskSpaceGuard.createWithUsageSource(u::get, Duration.ofMillis(50), sched)) {
            guard.check();
            assertThat(guard.status()).isEqualTo(DiskSpaceGuard.Status.OK);
            assertThat(guard.currentRatio()).isEqualTo(0.50);
        } finally {
            sched.shutdownNow();
        }
    }

    @Test
    void aboveWarningThresholdSetsWarning() {
        AtomicReference<DiskSpaceGuard.DiskUsage> u = new AtomicReference<>(usage(0.95));
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        try (DiskSpaceGuard guard =
                DiskSpaceGuard.createWithUsageSource(u::get, Duration.ofMillis(50), sched)) {
            guard.check();
            assertThat(guard.status()).isEqualTo(DiskSpaceGuard.Status.WARNING);
        } finally {
            sched.shutdownNow();
        }
    }

    @Test
    void aboveHardLimitBlocksWrites() {
        AtomicReference<DiskSpaceGuard.DiskUsage> u = new AtomicReference<>(usage(0.995));
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        try (DiskSpaceGuard guard =
                DiskSpaceGuard.createWithUsageSource(u::get, Duration.ofMillis(50), sched)) {
            guard.check();
            assertThat(guard.status()).isEqualTo(DiskSpaceGuard.Status.BLOCKED);
        } finally {
            sched.shutdownNow();
        }
    }

    @Test
    void enforceWritableThrowsWhenBlocked() {
        AtomicReference<DiskSpaceGuard.DiskUsage> u = new AtomicReference<>(usage(0.999));
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        try (DiskSpaceGuard guard =
                DiskSpaceGuard.createWithUsageSource(u::get, Duration.ofMillis(50), sched)) {
            guard.check();
            assertThatThrownBy(guard::enforceWritable)
                    .isInstanceOf(DiskFullException.class)
                    .hasMessageContaining("DISK_FULL")
                    .hasMessageContaining("99")
                    .hasMessageContaining("Free disk space or provision");
        } finally {
            sched.shutdownNow();
        }
    }

    @Test
    void enforceWritablePassesWhenOk() throws Exception {
        AtomicReference<DiskSpaceGuard.DiskUsage> u = new AtomicReference<>(usage(0.10));
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        try (DiskSpaceGuard guard =
                DiskSpaceGuard.createWithUsageSource(u::get, Duration.ofMillis(50), sched)) {
            guard.check();
            guard.enforceWritable(); // must not throw
        } finally {
            sched.shutdownNow();
        }
    }

    @Test
    void statusTransitionsAreLogged() {
        AtomicReference<DiskSpaceGuard.DiskUsage> u = new AtomicReference<>(usage(0.50));
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        // Capture stderr where the guard logs transitions.
        PrintStream originalErr = System.err;
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        System.setErr(new PrintStream(buffer));
        try (DiskSpaceGuard guard =
                DiskSpaceGuard.createWithUsageSource(u::get, Duration.ofMillis(50), sched)) {
            guard.check(); // OK initially → no transition logged (still OK)
            u.set(usage(0.95));
            guard.check(); // OK → WARNING
            u.set(usage(0.999));
            guard.check(); // WARNING → BLOCKED
            u.set(usage(0.10));
            guard.check(); // BLOCKED → OK (recovery)
        } finally {
            System.setErr(originalErr);
            sched.shutdownNow();
        }
        String log = buffer.toString();
        assertThat(log).contains("WARNING").contains("BLOCKED").contains("OK → WARNING");
    }

    @Test
    void metricsReflectCurrentStatus() {
        AtomicReference<DiskSpaceGuard.DiskUsage> u = new AtomicReference<>(usage(0.95));
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        try (DiskSpaceGuard guard =
                DiskSpaceGuard.createWithUsageSource(u::get, Duration.ofMillis(50), sched)) {
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            guard.registerMetrics(registry, "node-A");
            guard.check();

            Double ratio =
                    registry.find("onde.disk.usage_ratio").tag("node_id", "node-A").gauge().value();
            Double status =
                    registry.find("onde.disk.status").tag("node_id", "node-A").gauge().value();
            Double freeBytes =
                    registry.find("onde.disk.free_bytes").tag("node_id", "node-A").gauge().value();
            assertThat(ratio).isCloseTo(0.95, org.assertj.core.data.Offset.offset(1e-9));
            assertThat(status).isEqualTo(1.0); // WARNING
            assertThat(freeBytes).isEqualTo(50_000.0);
        } finally {
            sched.shutdownNow();
        }
    }
}
