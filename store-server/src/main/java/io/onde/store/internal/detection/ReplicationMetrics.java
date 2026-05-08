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
package io.onde.store.internal.detection;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.onde.store.replication.GracePeriodManager;
import java.util.Objects;

/**
 * Registers the operational metrics required by prompt 02.04. One gauge:
 *
 * <ul>
 *   <li>{@code onde.replication.phi} — the current Phi Accrual suspicion value for the primary's
 *       view of its backup. Tagged with {@code node_id} so multi-node deployments can be filtered.
 * </ul>
 *
 * <p>Exposed via the standard Micrometer {@link MeterRegistry} so any backend (Prometheus, Datadog,
 * JMX, log) can scrape it without further wiring on the Onde side.
 *
 * <p>Future prompts can add complementary metrics — degraded event count, grace-period remaining,
 * pending-recovery depth — alongside the same registry.
 */
public final class ReplicationMetrics {

    private ReplicationMetrics() {}

    /**
     * Bind {@code onde.replication.phi} to the supplied detector and {@code
     * onde.replication.degraded.pending} to the manager. Idempotent only with respect to
     * registration order — calling twice on the same registry registers two gauges.
     */
    public static void register(
            MeterRegistry registry,
            String nodeId,
            PhiAccrualDetector detector,
            GracePeriodManager manager) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(detector, "detector");
        Tags tags = Tags.of("node_id", nodeId);

        Gauge.builder("onde.replication.phi", detector, PhiAccrualDetector::phi)
                .description(
                        "Phi Accrual suspicion value for the primary's view of its backup."
                                + " Higher = more likely the backup has failed.")
                .tags(tags)
                .register(registry);

        if (manager != null) {
            Gauge.builder(
                            "onde.replication.degraded.pending",
                            manager,
                            m -> (double) m.pendingRecoveryCount())
                    .description(
                            "Events written during a DEGRADED window that have not yet been"
                                    + " replayed to the backup.")
                    .tags(tags)
                    .register(registry);

            Gauge.builder("onde.replication.state", manager, m -> stateAsDouble(m.state()))
                    .description(
                            "0=HEALTHY, 1=DEGRADED, 2=WRITE_BLOCKED — the primary's"
                                    + " replication state machine.")
                    .tags(tags)
                    .register(registry);
        }
    }

    private static double stateAsDouble(GracePeriodManager.State state) {
        return switch (state) {
            case HEALTHY -> 0.0;
            case DEGRADED -> 1.0;
            case WRITE_BLOCKED -> 2.0;
        };
    }
}
