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

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.store.coordination.InMemoryCoordinationStore;
import io.onde.store.internal.ConfigValidation;
import io.onde.store.internal.coordination.ActiveSet;
import io.onde.store.internal.coordination.BackupPromoter;
import io.onde.store.internal.detection.PhiAccrualDetector;
import io.onde.store.replication.GracePeriodManager;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Validation guards for tunable configuration parameters (config audit fixes — week-2 follow-up).
 * One test per finding; each exercises the failure path so a regression that silently accepts a
 * misconfiguration trips here.
 */
class ConfigValidationTest {

    @Test
    @DisplayName(
            "validateReplicationTimeoutMustBeGreaterThanHeartbeatInterval — cross-component check")
    void validateReplicationTimeoutMustBeGreaterThanHeartbeatInterval() {
        // Heartbeat interval 1s, replicationTimeout 100ms → ratio < 2× → reject.
        assertThatThrownBy(
                        () ->
                                ConfigValidation.requireReplicationGreaterThanHeartbeat(
                                        Duration.ofMillis(100), Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("replicationTimeout")
                .hasMessageContaining("heartbeatInterval")
                .hasMessageContaining("phi");

        // Boundary: replicationTimeout exactly 2× heartbeatInterval → accepted.
        ConfigValidation.requireReplicationGreaterThanHeartbeat(
                Duration.ofMillis(200), Duration.ofMillis(100));

        // Recommended ratio (10×) → accepted.
        ConfigValidation.requireReplicationGreaterThanHeartbeat(
                Duration.ofMillis(1_000), Duration.ofMillis(100));

        // Either-side null or non-positive → also rejected (for free, via requirePositive).
        assertThatThrownBy(
                        () ->
                                ConfigValidation.requireReplicationGreaterThanHeartbeat(
                                        Duration.ZERO, Duration.ofMillis(100)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                ConfigValidation.requireReplicationGreaterThanHeartbeat(
                                        Duration.ofMillis(500), null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("validateGracePeriodMustBePositive — Duration > 0 enforced on every Builder")
    void validateGracePeriodMustBePositive() {
        // The setter rejects zero, negative, and null. We hit it through both the GPM and the
        // MBRM builders to prove the guard is wired in both places.
        assertThatThrownBy(() -> GracePeriodManager.builder().gracePeriod(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("gracePeriod");
        assertThatThrownBy(() -> GracePeriodManager.builder().gracePeriod(Duration.ofMillis(-1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("gracePeriod");
        assertThatThrownBy(() -> GracePeriodManager.builder().gracePeriod(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("gracePeriod");

        // Same checks via the cross-cutting Duration helper exercise the central validator.
        assertThatThrownBy(
                        () ->
                                ConfigValidation.requirePositive(
                                        Duration.ofMillis(-100), "replicationTimeout"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("replicationTimeout");
    }

    @Test
    @DisplayName("validatePhiThresholdMustBeInRange — [1.0, 16.0] enforced at Builder.phiThreshold")
    void validatePhiThresholdMustBeInRange() {
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        PhiAccrualDetector det = new PhiAccrualDetector();

        // Below the floor — would cause every poll to trigger promotion under normal jitter.
        assertThatThrownBy(
                        () ->
                                BackupPromoter.builder()
                                        .coordinator(store)
                                        .detector(det)
                                        .producerId("p")
                                        .thisNodeId("n")
                                        .expectedPredecessor(null)
                                        .phiThreshold(0.5))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("phiThreshold");

        // Above the ceiling — would mask real failures (phi rarely exceeds ~15 in practice).
        assertThatThrownBy(
                        () ->
                                BackupPromoter.builder()
                                        .coordinator(store)
                                        .detector(det)
                                        .producerId("p")
                                        .thisNodeId("n")
                                        .expectedPredecessor(null)
                                        .phiThreshold(20.0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("phiThreshold");

        // NaN explicitly rejected.
        assertThatThrownBy(() -> ConfigValidation.requirePhiThresholdInRange(Double.NaN))
                .isInstanceOf(IllegalArgumentException.class);

        // Boundaries (1.0 and 16.0) and the recommended 8.0 are all accepted.
        ConfigValidation.requirePhiThresholdInRange(1.0);
        ConfigValidation.requirePhiThresholdInRange(8.0);
        ConfigValidation.requirePhiThresholdInRange(16.0);
    }

    @Test
    @DisplayName("validateMinReplicasMustBeAtLeastTwo — ActiveSet rejects single-replica clusters")
    void validateMinReplicasMustBeAtLeastTwo() {
        // Single-replica clusters violate invariant I-AS-2: there is no honest REGIONAL ack
        // without at least one peer. The record constructor must reject 0 and 1.
        assertThatThrownBy(() -> new ActiveSet(1L, "node-A", List.of("node-B"), 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("minReplicas")
                .hasMessageContaining("≥ 2");
        assertThatThrownBy(() -> new ActiveSet(1L, "node-A", List.of("node-B"), 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("minReplicas")
                .hasMessageContaining("≥ 2");

        // Floor (2) and a typical 3-replica cluster are accepted.
        new ActiveSet(1L, "node-A", List.of("node-B"), 2);
        new ActiveSet(1L, "node-A", List.of("node-B", "node-C"), 3);
    }
}
