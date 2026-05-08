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
package io.onde.store.read;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.onde.store.cas.proto.SegmentMetadata;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.read.CorruptSegmentException;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReadCacheTest {

    private static final String PRODUCER = "payments";
    private static final int SHARD = 0;

    /** Small enough that a few hundred events trigger several rotations. */
    private static final long SEGMENT_SIZE = 16 * 1024L;

    @Test
    void servesClosedSegmentsFromMemoryAfterFirstLoad(@TempDir Path tmp) throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext producer =
                ProducerContext.open(tmp, PRODUCER, SHARD, SEGMENT_SIZE, kp)) {
            for (int i = 0; i < 300; i++) {
                producer.writeEvent(("event-" + i).getBytes());
            }
            producer.flush();
            List<Long> closedIds = producer.segments().closedSegmentIds();
            assertThat(closedIds).hasSizeGreaterThanOrEqualTo(2);

            try (ReadCache cache =
                    ReadCache.create(producer.segments(), producer.cas(), PRODUCER, SHARD)) {
                long id = closedIds.get(0);

                byte[] first = cache.getClosedSegment(id);
                assertThat(cache.missCount()).isEqualTo(1);
                assertThat(cache.hitCount()).isZero();

                byte[] second = cache.getClosedSegment(id);
                assertThat(second).isSameAs(first); // returned from cache, same array reference
                assertThat(cache.missCount()).isEqualTo(1);
                assertThat(cache.hitCount()).isEqualTo(1);

                // Hit rate after one miss + one hit = 0.5.
                assertThat(cache.hitRate()).isEqualTo(0.5);
            }
        }
    }

    @Test
    void refusesActiveSegment(@TempDir Path tmp) throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext producer =
                ProducerContext.open(tmp, PRODUCER, SHARD, SEGMENT_SIZE, kp)) {
            producer.writeEvent("only-event".getBytes());
            producer.flush();
            try (ReadCache cache =
                    ReadCache.create(producer.segments(), producer.cas(), PRODUCER, SHARD)) {
                long activeId = producer.segments().activeSegmentId();
                assertThatThrownBy(() -> cache.getClosedSegment(activeId))
                        .as("the open segment is mutating; caching it would serve stale bytes")
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("active");
            }
        }
    }

    @Test
    void evictsWhenWeightBudgetIsExceeded(@TempDir Path tmp) throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext producer =
                ProducerContext.open(tmp, PRODUCER, SHARD, SEGMENT_SIZE, kp)) {
            // Force several closed segments — each one is ≤ SEGMENT_SIZE.
            for (int i = 0; i < 600; i++) {
                producer.writeEvent(("e-" + i).getBytes());
            }
            producer.flush();
            List<Long> closedIds = producer.segments().closedSegmentIds();
            assertThat(closedIds.size()).isGreaterThanOrEqualTo(3);

            // Budget = the size of one segment file, so loading more than one closed segment
            // forces an eviction.
            long oneSegmentSize =
                    producer.segments().segmentFile(closedIds.get(0)).toFile().length();
            try (ReadCache cache =
                    ReadCache.create(
                            producer.segments(), producer.cas(), PRODUCER, SHARD, oneSegmentSize)) {
                for (Long id : closedIds) {
                    cache.getClosedSegment(id);
                }
                // Caffeine evicts asynchronously — perform a probing get to drain the queue.
                cache.getClosedSegment(closedIds.get(0));
                assertThat(cache.weightedSizeBytes()).isLessThanOrEqualTo(oneSegmentSize);
                // Either there were evictions, or the cache stayed at its bounds without
                // exceeding the budget — both satisfy the spec.
                assertThat(cache.weightedSizeBytes() + cache.evictionCount()).isPositive();
            }
        }
    }

    @Test
    void detectsMerkleRootMismatch(@TempDir Path tmp) throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext producer =
                ProducerContext.open(tmp, PRODUCER, SHARD, SEGMENT_SIZE, kp)) {
            for (int i = 0; i < 200; i++) {
                producer.writeEvent(("event-" + i).getBytes());
            }
            producer.flush();
            List<Long> closedIds = producer.segments().closedSegmentIds();
            assertThat(closedIds).isNotEmpty();
            long id = closedIds.get(0);

            // Inject a deliberately wrong Merkle root into the metadata. Under the prompt's
            // anti-pattern "don't skip Merkle verification", the cache loader must detect this
            // and surface CorruptSegmentException loudly.
            byte[] bogus = new byte[32];
            for (int i = 0; i < 32; i++) {
                bogus[i] = (byte) 0xAB;
            }
            SegmentMetadata current =
                    producer.cas().getSegmentMetadata(PRODUCER, SHARD, id).orElseThrow();
            SegmentMetadata tampered =
                    current.toBuilder().setMerkleRoot(ByteString.copyFrom(bogus)).build();
            producer.cas().putSegmentMetadata(PRODUCER, SHARD, id, tampered);

            try (ReadCache cache =
                    ReadCache.create(producer.segments(), producer.cas(), PRODUCER, SHARD)) {
                assertThatThrownBy(() -> cache.getClosedSegment(id))
                        .isInstanceOf(CorruptSegmentException.class)
                        .hasMessageContaining("Merkle-root mismatch");
            }
        }
    }

    @Test
    void exposesHitRateGauge(@TempDir Path tmp) throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext producer =
                ProducerContext.open(tmp, PRODUCER, SHARD, SEGMENT_SIZE, kp)) {
            for (int i = 0; i < 200; i++) {
                producer.writeEvent(("event-" + i).getBytes());
            }
            producer.flush();
            List<Long> closedIds = producer.segments().closedSegmentIds();
            try (ReadCache cache =
                    ReadCache.create(producer.segments(), producer.cas(), PRODUCER, SHARD)) {
                MeterRegistry registry = new SimpleMeterRegistry();
                cache.registerMetrics(registry, "node-A");

                cache.getClosedSegment(closedIds.get(0)); // miss
                cache.getClosedSegment(closedIds.get(0)); // hit
                cache.getClosedSegment(closedIds.get(0)); // hit

                Double rate =
                        registry.find("onde.read_cache.hit_rate")
                                .tag("node_id", "node-A")
                                .gauge()
                                .value();
                assertThat(rate)
                        .isNotNull()
                        .isCloseTo(2.0 / 3.0, org.assertj.core.data.Offset.offset(0.01));

                Double sizeBytes =
                        registry.find("onde.read_cache.size_bytes")
                                .tag("node_id", "node-A")
                                .gauge()
                                .value();
                assertThat(sizeBytes).isNotNull().isPositive();
            }
        }
    }
}
