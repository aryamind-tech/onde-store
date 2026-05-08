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
package io.onde.store.witness;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.event.OndeEvent;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.witness.OndeStoreEventSource;
import io.onde.store.producer.ProducerContext;
import io.onde.verify.spec.SchemaRegistry;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Adapter tests for {@link OndeStoreEventSource}: open a real {@link ProducerContext}, write a
 * handful of events, and confirm the HLC filtering, public-key resolution, and producer-id guards
 * behave as documented. The proof-generation pipeline itself is exercised by {@link
 * NativeProofGeneratorTest} against an in-memory source.
 */
class OndeStoreEventSourceTest {

    private static final String PRODUCER = "test/witness-source";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 64L * 1024;

    @TempDir Path dataDir;

    @Test
    void filtersEventsByHlcRange() throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER, SHARD, SEGMENT_SIZE, kp)) {
            for (int i = 0; i < 6; i++) {
                ctx.writeEvent(("payload-" + i).getBytes());
            }

            OndeStoreEventSource source =
                    new OndeStoreEventSource(
                            ctx, kp.getPublic(), SchemaRegistry.getDefaultInstance());

            // Pick an HLC range that should cover at least the middle few events.
            // Use a wide range to tolerate HLC implementation; we then assert filtering by
            // sampling the event HLCs out of the unfiltered iterator first.
            List<OndeEvent> all;
            try (Stream<OndeEvent> stream = source.events(PRODUCER, 0, Long.MAX_VALUE)) {
                all = stream.toList();
            }
            assertThat(all).hasSize(6);

            long minHlc = all.stream().mapToLong(OndeEvent::hlc).min().orElseThrow();
            long maxHlc = all.stream().mapToLong(OndeEvent::hlc).max().orElseThrow();
            assertThat(minHlc).isLessThanOrEqualTo(maxHlc);

            try (Stream<OndeEvent> stream = source.events(PRODUCER, minHlc, minHlc)) {
                List<OndeEvent> firstOnly = stream.toList();
                assertThat(firstOnly)
                        .extracting(OndeEvent::hlc)
                        .allMatch(hlc -> hlc.equals(minHlc));
            }
        }
    }

    @Test
    void publicKeyForReturnsTheKey() throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER, SHARD, SEGMENT_SIZE, kp)) {
            OndeStoreEventSource source =
                    new OndeStoreEventSource(
                            ctx, kp.getPublic(), SchemaRegistry.getDefaultInstance());
            assertThat(source.publicKeyFor(PRODUCER)).isEqualTo(kp.getPublic());
        }
    }

    @Test
    void publicKeyForRejectsForeignProducer() throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER, SHARD, SEGMENT_SIZE, kp)) {
            OndeStoreEventSource source =
                    new OndeStoreEventSource(
                            ctx, kp.getPublic(), SchemaRegistry.getDefaultInstance());
            assertThatThrownBy(() -> source.publicKeyFor("someone/else"))
                    .isInstanceOf(NoSuchElementException.class);
        }
    }

    @Test
    void eventsRejectsForeignProducer() throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER, SHARD, SEGMENT_SIZE, kp)) {
            OndeStoreEventSource source =
                    new OndeStoreEventSource(
                            ctx, kp.getPublic(), SchemaRegistry.getDefaultInstance());
            assertThatThrownBy(() -> source.events("someone/else", 0, 100))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void eventsRejectsInvertedHlcBounds() throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER, SHARD, SEGMENT_SIZE, kp)) {
            OndeStoreEventSource source =
                    new OndeStoreEventSource(
                            ctx, kp.getPublic(), SchemaRegistry.getDefaultInstance());
            assertThatThrownBy(() -> source.events(PRODUCER, 100, 50))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }
}
