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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import io.onde.store.internal.coordination.EtcdCoordinator;
import io.onde.store.internal.coordination.EtcdUnavailableException;
/**
 * Reachability-gauge integration tests for {@link EtcdCoordinator} (prompt 02.10, Gap C — deferred
 * from the original 02.10 PR). Mirrors the testcontainer scaffolding from {@code
 * ThreeNodeClusterIntegrationTest} and the pure unit-style scaffolding from {@code
 * BackupPromoterTest}: a real etcd Testcontainer for the success case, and a pointed-at-nothing
 * EtcdCoordinator for the failure case (no container — connection refused on any RPC trips
 * markFailure deterministically without race-prone container teardown timing).
 */
@Testcontainers
class EtcdCoordinatorTest {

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

    private static final String PRODUCER_ID = "payments-coord-test";

    private static String etcdEndpoint() {
        // jetcd's "ip:" name resolver cannot resolve "localhost" — pin to 127.0.0.1.
        String host = ETCD.getHost();
        if ("localhost".equals(host)) {
            host = "127.0.0.1";
        }
        return "http://" + host + ":" + ETCD.getMappedPort(2379);
    }

    @Test
    @DisplayName(
            "successful etcd RPC keeps reachable=1 and last_success_age_seconds bounded near zero")
    void reachableGaugeOnSuccess() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try (EtcdCoordinator etcd = EtcdCoordinator.connect(etcdEndpoint())) {
            etcd.registerMetrics(registry, "node-coord-success");

            Gauge reachable =
                    registry.find("onde.coordination.etcd.reachable")
                            .tag("node_id", "node-coord-success")
                            .gauge();
            Gauge ageSeconds =
                    registry.find("onde.coordination.etcd.last_success_age_seconds")
                            .tag("node_id", "node-coord-success")
                            .gauge();
            assertThat(reachable).as("reachable gauge must be registered").isNotNull();
            assertThat(ageSeconds).as("age gauge must be registered").isNotNull();

            // Initial state per EtcdCoordinator javadoc: "reachable, age 0".
            assertThat(reachable.value()).as("initial reachable").isEqualTo(1.0);

            // Trigger a real RPC against the live container; getCurrentPrimary on a producer
            // that has no record returns Optional.empty(), still hits etcd, and refreshes the
            // markSuccess timestamps.
            assertThat(etcd.getCurrentPrimary(PRODUCER_ID)).isEmpty();

            // After success: reachable still 1, age very small (just refreshed).
            assertThat(reachable.value()).as("post-success reachable").isEqualTo(1.0);
            assertThat(ageSeconds.value())
                    .as("age must be near zero immediately after a successful RPC")
                    .isLessThan(1.0);
            assertThat(etcd.isEtcdReachable()).isTrue();

            // Confirm the gauge tracks: a second success, after a small wall-clock pause, must
            // reset age back to small. This proves markSuccess is wired to the gauge, not just
            // initial-state.
            Thread.sleep(50);
            assertThat(etcd.tryBecomePrimary(PRODUCER_ID, 0L, 1L, "node-coord-success")).isTrue();
            assertThat(reachable.value()).isEqualTo(1.0);
            assertThat(ageSeconds.value())
                    .as("a fresh success must keep age below the 50ms pause + slack")
                    .isLessThan(0.5);
        }
    }

    @Test
    @DisplayName("failed etcd RPC flips reachable to 0 and stops refreshing the age gauge")
    void reachableGaugeOnFailure() throws Exception {
        // Per-method ad-hoc container: connect() now probes etcd synchronously, so a bad
        // endpoint never reaches the gauge code at all (covered by
        // validateEtcdEndpointReachableAtConnect below). To exercise the gauge transition we
        // need a real etcd that's reachable at connect() and then becomes unreachable at
        // runtime — start a per-test container, connect, stop the container, observe the
        // failure path. Cost: ~1s container start + ~1s stop, acceptable for a single test.
        try (GenericContainer<?> ad =
                new GenericContainer<>(
                                DockerImageName.parse("gcr.io/etcd-development/etcd:v3.5.18"))
                        .withCommand(
                                "etcd",
                                "--listen-client-urls",
                                "http://0.0.0.0:2379",
                                "--advertise-client-urls",
                                "http://0.0.0.0:2379")
                        .withExposedPorts(2379)) {
            ad.start();
            String adHost = "localhost".equals(ad.getHost()) ? "127.0.0.1" : ad.getHost();
            String adEndpoint = "http://" + adHost + ":" + ad.getMappedPort(2379);

            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            try (EtcdCoordinator etcd =
                    EtcdCoordinator.connect(adEndpoint, Duration.ofMillis(1500))) {
                etcd.registerMetrics(registry, "node-coord-failure");

                Gauge reachable =
                        registry.find("onde.coordination.etcd.reachable")
                                .tag("node_id", "node-coord-failure")
                                .gauge();
                Gauge ageSeconds =
                        registry.find("onde.coordination.etcd.last_success_age_seconds")
                                .tag("node_id", "node-coord-failure")
                                .gauge();
                assertThat(reachable).isNotNull();
                assertThat(ageSeconds).isNotNull();

                // Probe succeeded → reachable=1.
                assertThat(reachable.value()).isEqualTo(1.0);
                double ageBefore = ageSeconds.value();

                // Stop etcd. The gRPC channel stays open from the client's perspective until
                // it tries to send another request.
                ad.stop();
                Thread.sleep(200);

                // Next RPC fails — markFailure flips reachable→0; age keeps growing because
                // lastSuccessNanos is NOT touched on failure.
                assertThatThrownBy(() -> etcd.getCurrentPrimary(PRODUCER_ID))
                        .isInstanceOf(EtcdUnavailableException.class);

                assertThat(reachable.value())
                        .as("failed RPC must flip the reachable gauge to 0")
                        .isEqualTo(0.0);
                assertThat(etcd.isEtcdReachable()).isFalse();
                assertThat(ageSeconds.value())
                        .as("age must reflect time since last success (no refresh on failure)")
                        .isGreaterThanOrEqualTo(ageBefore + 0.1);
            }
        }
    }

    @Test
    @DisplayName(
            "validateEtcdEndpointReachableAtConnect — connect() probes etcd and fails fast on"
                    + " an unreachable endpoint")
    void validateEtcdEndpointReachableAtConnect() {
        // Port 1 is not bound by anything on a CI host. The probe must surface the failure
        // synchronously as IllegalStateException — not as a deferred EtcdUnavailableException
        // from the first promotion poll hours later (config audit fix #4).
        assertThatThrownBy(
                        () -> EtcdCoordinator.connect("http://127.0.0.1:1", Duration.ofMillis(500)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("http://127.0.0.1:1");

        // Malformed URL string — same fail-fast behaviour, not a silent acceptance.
        assertThatThrownBy(
                        () ->
                                EtcdCoordinator.connect(
                                        "definitely-not-a-url", Duration.ofMillis(500)))
                .isInstanceOf(RuntimeException.class);
    }
}
