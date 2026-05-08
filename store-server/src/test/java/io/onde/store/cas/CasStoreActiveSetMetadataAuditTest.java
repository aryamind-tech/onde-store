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
package io.onde.store.cas;

import static org.assertj.core.api.Assertions.assertThat;

import io.onde.protocol.event.EventHash;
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
 * Audit-API tests for prompt 02.08b — exercises the {@link
 * ProducerContext#findEventsMissingActiveSetMetadata} helper that walks the chain forward from a
 * starting hash and returns events whose {@code cf_active_set_meta} entry is absent. This is the
 * foundation of the startup audit gauge and the future {@code .owp} verifier's gap detection
 * (invariant I-AS-4 negative coverage).
 */
class CasStoreActiveSetMetadataAuditTest {

    private static final String PRODUCER = "payments";

    private static ActiveSetMetadata stubMetadata() {
        return ActiveSetMetadata.newBuilder()
                .setActiveSetGeneration(1L)
                .setPrimaryNodeId("node-A")
                .setMinReplicas(1)
                .build();
    }

    @Test
    @DisplayName(
            "findEventsMissingActiveSetMetadata returns events without metadata in chain order")
    void detectsEventsWithoutMetadata(@TempDir Path tmp) throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext producer =
                ProducerContext.open(tmp.resolve("data"), PRODUCER, 0, 64L * 1024 * 1024, kp)) {

            List<EventHash> withMetadataEarly = appendEvents(producer, 10);
            for (EventHash h : withMetadataEarly) {
                producer.cas().putActiveSetMetadata(h, stubMetadata());
            }

            // Three events with NO metadata recorded — these are the audit's expected output.
            List<EventHash> missing = appendEvents(producer, 3);

            List<EventHash> withMetadataLate = appendEvents(producer, 5);
            for (EventHash h : withMetadataLate) {
                producer.cas().putActiveSetMetadata(h, stubMetadata());
            }

            List<EventHash> result =
                    producer.findEventsMissingActiveSetMetadata(EventHash.GENESIS, 100);
            assertThat(result)
                    .as("returns the 3 missing events in chain order")
                    .containsExactlyElementsOf(missing);
        }
    }

    @Test
    @DisplayName("findEventsMissingActiveSetMetadata returns empty for a fully-covered chain")
    void emptyResultForCompleteChain(@TempDir Path tmp) throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext producer =
                ProducerContext.open(tmp.resolve("data"), PRODUCER, 0, 64L * 1024 * 1024, kp)) {
            List<EventHash> hashes = appendEvents(producer, 50);
            for (EventHash h : hashes) {
                producer.cas().putActiveSetMetadata(h, stubMetadata());
            }
            List<EventHash> result =
                    producer.findEventsMissingActiveSetMetadata(EventHash.GENESIS, 1000);
            assertThat(result).isEmpty();
        }
    }

    @Test
    @DisplayName("findEventsMissingActiveSetMetadata respects maxResults bound")
    void respectsMaxResults(@TempDir Path tmp) throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext producer =
                ProducerContext.open(tmp.resolve("data"), PRODUCER, 0, 64L * 1024 * 1024, kp)) {
            // 100 events, none with metadata.
            List<EventHash> all = appendEvents(producer, 100);

            List<EventHash> result =
                    producer.findEventsMissingActiveSetMetadata(EventHash.GENESIS, 10);
            assertThat(result)
                    .as("scan capped at maxResults — first 10 in chain order")
                    .hasSize(10)
                    .containsExactlyElementsOf(all.subList(0, 10));
        }
    }

    private static List<EventHash> appendEvents(ProducerContext producer, int n)
            throws IOException {
        List<EventHash> hashes = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            hashes.add(producer.writeEvent(("payload-" + i).getBytes()).hash());
        }
        producer.flush();
        return hashes;
    }
}
