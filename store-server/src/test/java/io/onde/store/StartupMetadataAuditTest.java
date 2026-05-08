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

import io.micrometer.core.instrument.Gauge;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.cas.proto.ActiveSetMetadata;
import io.onde.store.crypto.KeyManager;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Startup audit tests for prompt 02.08b — exercises {@link OndeNodeServer}'s post-recovery scan
 * that flags events without active-set metadata. The metric {@code
 * onde.metadata.active_set.gap_count} is the operator-visible signal; these tests assert it
 * surfaces the right value without depending on log capture (multi-test stderr capture is brittle).
 */
class StartupMetadataAuditTest {

    private static final String PRODUCER = "payments";
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;

    private static OndeNodeServerConfig configFor(Path dataDir, KeyPair kp) {
        return OndeNodeServerConfig.builder()
                .port(0)
                .dataDir(dataDir)
                .nodeId("node-test")
                .producerId(PRODUCER)
                .shardId(0)
                .segmentSize(SEGMENT_SIZE)
                .keyPair(kp)
                .tlsEnabled(false)
                .build();
    }

    private static ActiveSetMetadata stubMetadata() {
        return ActiveSetMetadata.newBuilder()
                .setActiveSetGeneration(1L)
                .setPrimaryNodeId("node-test")
                .setMinReplicas(1)
                .build();
    }

    private static List<OndeEvent> appendEvents(ProducerContext producer, int n)
            throws IOException {
        List<OndeEvent> events = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            events.add(producer.writeEvent(("payload-" + i).getBytes()));
        }
        producer.flush();
        return events;
    }

    @Test
    @DisplayName(
            "startup audit reports gap count via onde.metadata.active_set.gap_count gauge"
                    + " (5 of 50 missing)")
    void startupAuditReportsMetadataGaps(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        Path dataDir = tmp.resolve("node");

        // Phase 1 — build the chain offline. Populate metadata for all but 5 events.
        try (ProducerContext producer =
                ProducerContext.open(dataDir, PRODUCER, 0, SEGMENT_SIZE, kp)) {
            List<OndeEvent> events = appendEvents(producer, 50);
            // Skip indexes 10, 20, 30, 40, 45 — those are the "missing" ones.
            for (int i = 0; i < events.size(); i++) {
                if (i == 10 || i == 20 || i == 30 || i == 40 || i == 45) {
                    continue;
                }
                producer.cas().putActiveSetMetadata(events.get(i).hash(), stubMetadata());
            }
        }

        // Phase 2 — start the server and verify the gauge.
        try (OndeNodeServer server = OndeNodeServer.start(configFor(dataDir, kp))) {
            assertThat(server.activeSetMetadataGapCount())
                    .as("gap count read directly from server")
                    .isEqualTo(5);

            Gauge gauge =
                    server.meterRegistry()
                            .find("onde.metadata.active_set.gap_count")
                            .tag("node_id", "node-test")
                            .gauge();
            assertThat(gauge).as("gauge registered").isNotNull();
            assertThat(gauge.value()).isEqualTo(5.0);
        }
    }

    @Test
    @DisplayName("startup audit reports zero gaps when every event has metadata")
    void startupAuditReportsZeroGapsForCompleteChain(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        Path dataDir = tmp.resolve("node");

        try (ProducerContext producer =
                ProducerContext.open(dataDir, PRODUCER, 0, SEGMENT_SIZE, kp)) {
            List<OndeEvent> events = appendEvents(producer, 50);
            for (OndeEvent event : events) {
                producer.cas().putActiveSetMetadata(event.hash(), stubMetadata());
            }
        }

        try (OndeNodeServer server = OndeNodeServer.start(configFor(dataDir, kp))) {
            assertThat(server.activeSetMetadataGapCount()).isZero();
            Gauge gauge =
                    server.meterRegistry()
                            .find("onde.metadata.active_set.gap_count")
                            .tag("node_id", "node-test")
                            .gauge();
            assertThat(gauge).isNotNull();
            assertThat(gauge.value()).isZero();
            // Reference unused parameter so Spotless / linters don't complain about static helpers.
            assertThat(EventHash.GENESIS).isNotNull();
        }
    }
}
