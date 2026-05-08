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
package io.onde.store.internal;

import java.time.Duration;
import java.util.Objects;

/**
 * Shared validation helpers for tunable configuration parameters (prompt 02.10c follow-up — config
 * audit fixes). Centralised so the same range / sign / cross-component rules are enforced
 * identically by every Builder, rather than each component re-implementing them.
 *
 * <p>Each method throws {@link IllegalArgumentException} with an actionable message — the operator
 * sees both the parameter name and the offending value, plus a short note on the recommended range
 * where applicable. None of these helpers run on a hot path; cost is irrelevant.
 */
public final class ConfigValidation {

    /**
     * Lower bound on the phi-accrual suspicion threshold — below this, jitter triggers failover.
     */
    public static final double PHI_THRESHOLD_MIN = 1.0;

    /**
     * Upper bound on the phi-accrual suspicion threshold — above this, real failures go undetected.
     */
    public static final double PHI_THRESHOLD_MAX = 16.0;

    /**
     * Required headroom factor between {@code replicationTimeout} and {@code heartbeatInterval}.
     * Two heartbeat intervals is the minimum needed for phi to refresh between consecutive
     * replication attempts; below that, every replication times out before any heartbeat can mark
     * the peer healthy, which forces spurious failovers under healthy network conditions.
     */
    public static final long REPLICATION_HEARTBEAT_RATIO = 2L;

    private ConfigValidation() {
        // utility class — not instantiable
    }

    /**
     * Require {@code d} to be non-null and strictly positive. Returns it for fluent chaining.
     *
     * @throws IllegalArgumentException if {@code d} is null, zero, or negative
     */
    public static Duration requirePositive(Duration d, String name) {
        Objects.requireNonNull(name, "name");
        if (d == null) {
            throw new IllegalArgumentException(name + " must not be null");
        }
        if (d.isZero() || d.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive: " + d);
        }
        return d;
    }

    /**
     * Require {@code threshold} to fall in {@code [PHI_THRESHOLD_MIN, PHI_THRESHOLD_MAX]} —
     * Cassandra/Akka recommend 8.0 for typical deployments. Below 1.0, normal jitter trips the
     * detector; above 16.0, even genuine failures stay below threshold long enough to mask outages.
     *
     * @throws IllegalArgumentException if {@code threshold} is outside the supported range or
     *     {@link Double#isNaN}
     */
    public static double requirePhiThresholdInRange(double threshold) {
        if (Double.isNaN(threshold)
                || threshold < PHI_THRESHOLD_MIN
                || threshold > PHI_THRESHOLD_MAX) {
            throw new IllegalArgumentException(
                    "phiThreshold must be in ["
                            + PHI_THRESHOLD_MIN
                            + ", "
                            + PHI_THRESHOLD_MAX
                            + "]: "
                            + threshold
                            + ". Cassandra/Akka recommend 8.0 for typical deployments.");
        }
        return threshold;
    }

    /**
     * Cross-component sanity check: {@code replicationTimeout} must be at least {@link
     * #REPLICATION_HEARTBEAT_RATIO} times the {@code heartbeatInterval}. Below that ratio, every
     * replication attempt times out before the next heartbeat can refresh phi, and the cluster
     * forces spurious failovers under healthy network conditions. The recommended ratio is ≥ 10×;
     * this helper enforces only the hard floor that protects the data plane from a clearly-broken
     * configuration.
     *
     * <p>Callers must invoke this when both timings are configured at the same call site (e.g., a
     * cluster-wide config bean). The single-node Builders do not call it because they don't see the
     * peer's heartbeat interval — that's a property of the deployment, not the component.
     *
     * @throws IllegalArgumentException if {@code replicationTimeout} is less than {@code
     *     heartbeatInterval} × {@link #REPLICATION_HEARTBEAT_RATIO}
     */
    public static void requireReplicationGreaterThanHeartbeat(
            Duration replicationTimeout, Duration heartbeatInterval) {
        requirePositive(replicationTimeout, "replicationTimeout");
        requirePositive(heartbeatInterval, "heartbeatInterval");
        long minMillis = heartbeatInterval.toMillis() * REPLICATION_HEARTBEAT_RATIO;
        if (replicationTimeout.toMillis() < minMillis) {
            throw new IllegalArgumentException(
                    "replicationTimeout ("
                            + replicationTimeout
                            + ") must be at least "
                            + REPLICATION_HEARTBEAT_RATIO
                            + "× heartbeatInterval ("
                            + heartbeatInterval
                            + ") to allow phi to refresh before timeout. Recommended:"
                            + " replicationTimeout ≥ 10× heartbeatInterval.");
        }
    }
}
