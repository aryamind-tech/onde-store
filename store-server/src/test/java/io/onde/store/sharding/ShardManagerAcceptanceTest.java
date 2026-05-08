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

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.producer.FsyncMode;
import io.onde.protocol.producer.WriteResult;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.sharding.InMemoryShardCoordinator;
import io.onde.store.internal.sharding.ShardCoordinator;
import io.onde.store.internal.sharding.ShardManager;
import io.onde.store.internal.sharding.ShardManagerConfig;
import io.onde.store.producer.ProducerContext;
import io.onde.store.segment.OndeSegment;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Acceptance tests for prompt 04.04 — Automatic Internal Log Sharding for Hot Producers.
 *
 * <p>Four invariants from the prompt:
 *
 * <ol>
 *   <li>Load test: write at high rate to a single producer — auto-sharding triggers, shard count
 *       grows beyond 1.
 *   <li>Same event key always hits the same shard (deterministic routing).
 *   <li>Different keys distribute uniformly-ish across shards.
 *   <li>Consumer receives events from all shards via the merged stream.
 * </ol>
 */
class ShardManagerAcceptanceTest {

    @TempDir Path tmp;

    private ShardManager manager;

    @AfterEach
    void close() throws Exception {
        if (manager != null) {
            manager.close();
            manager = null;
        }
    }

    @Test
    @DisplayName("auto-sharding triggers when EWMA crosses threshold — shards_count gauge grows")
    void autoShardingUnderLoad() throws Exception {
        AtomicLong now = new AtomicLong(0L);
        // Tight test config: 1 shard initially, 4 max, threshold 100 events/sec, 200ms window,
        // 100ms cooldown so multiple scale events can land within a few simulated seconds.
        ShardManagerConfig cfg =
                testConfig(tmp, "payments", 100, 4, Duration.ofMillis(200), Duration.ofMillis(100));
        manager = ShardManager.open(cfg, now::get);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        manager.registerMetrics(registry);

        assertThat(manager.currentShardCount()).isEqualTo(1);

        // Drive ~500 writes/sec for ~3 simulated seconds: 500 writes, advance clock 1 sec, repeat.
        for (int sec = 0; sec < 3; sec++) {
            for (int i = 0; i < 500; i++) {
                manager.write(
                        ("k" + sec + "-" + i).getBytes(StandardCharsets.UTF_8),
                        "payload".getBytes(StandardCharsets.UTF_8));
            }
            now.addAndGet(Duration.ofSeconds(1).toNanos());
        }

        // Auto-sharding should have triggered at least once — count > 1.
        assertThat(manager.currentShardCount())
                .as(
                        "expected auto-shard to trigger above 100/sec threshold, got rate=%.1f",
                        manager.currentRatePerSec())
                .isGreaterThan(1);

        // Metric reports the same count as the manager.
        Gauge gauge = registry.find("onde.producer.shards_count").gauge();
        assertThat(gauge).isNotNull();
        assertThat((int) gauge.value()).isEqualTo(manager.currentShardCount());
    }

    @Test
    @DisplayName("same event key always hits the same shard — deterministic routing")
    void deterministicRouting() throws Exception {
        ShardManagerConfig cfg =
                testConfig(
                        tmp,
                        "payments",
                        100_000,
                        4,
                        Duration.ofMillis(200),
                        Duration.ofMillis(100));
        manager = ShardManager.open(cfg);
        // Force-scale to 4 so routing has multiple options.
        manager.forceScaleUp(); // 1 → 2
        manager.forceScaleUp(); // 2 → 4
        assertThat(manager.currentShardCount()).isEqualTo(4);

        Map<String, Integer> firstAssignment = new HashMap<>();
        for (int i = 0; i < 100; i++) {
            String key = "account-" + i;
            int shard = manager.routeShard(key.getBytes(StandardCharsets.UTF_8));
            firstAssignment.put(key, shard);
        }
        for (Map.Entry<String, Integer> e : firstAssignment.entrySet()) {
            for (int trial = 0; trial < 50; trial++) {
                int shard = manager.routeShard(e.getKey().getBytes(StandardCharsets.UTF_8));
                assertThat(shard)
                        .as(
                                "key %s rerouted on retry: was %d, now %d",
                                e.getKey(), e.getValue(), shard)
                        .isEqualTo(e.getValue());
            }
        }
    }

    @Test
    @DisplayName("different keys distribute across shards — within ±25% of mean")
    void uniformDistribution() throws Exception {
        ShardManagerConfig cfg =
                testConfig(
                        tmp,
                        "payments",
                        100_000,
                        4,
                        Duration.ofMillis(200),
                        Duration.ofMillis(100));
        manager = ShardManager.open(cfg);
        manager.forceScaleUp(); // 1 → 2
        manager.forceScaleUp(); // 2 → 4
        assertThat(manager.currentShardCount()).isEqualTo(4);

        int total = 4000;
        Map<Integer, Integer> counts = new HashMap<>();
        Random rng = new Random(0x1234);
        for (int i = 0; i < total; i++) {
            byte[] key = new byte[24];
            rng.nextBytes(key);
            int s = manager.routeShard(key);
            counts.merge(s, 1, Integer::sum);
        }
        int expected = total / 4;
        int low = (int) (expected * 0.75);
        int high = (int) (expected * 1.25);
        for (int s = 0; s < 4; s++) {
            int c = counts.getOrDefault(s, 0);
            assertThat(c)
                    .as("shard %d landed %d events, expected within [%d, %d]", s, c, low, high)
                    .isBetween(low, high);
        }
    }

    @Test
    @DisplayName("consumer receives events from all shards via the merged stream")
    void consumerReceivesFromAllShards() throws Exception {
        ShardManagerConfig cfg =
                testConfig(
                        tmp,
                        "payments",
                        100_000,
                        4,
                        Duration.ofMillis(200),
                        Duration.ofMillis(100));
        manager = ShardManager.open(cfg);
        manager.forceScaleUp(); // 1 → 2
        manager.forceScaleUp(); // 2 → 4
        assertThat(manager.currentShardCount()).isEqualTo(4);

        Set<String> writtenPayloads = new HashSet<>();
        Set<Integer> shardsHit = new HashSet<>();
        // 200 writes with assorted keys spread across shards.
        for (int i = 0; i < 200; i++) {
            String key = "k-" + i;
            String payload = "payload-" + i;
            WriteResult result =
                    manager.write(
                            key.getBytes(StandardCharsets.UTF_8),
                            payload.getBytes(StandardCharsets.UTF_8));
            assertThat(result).isInstanceOf(WriteResult.Written.class);
            writtenPayloads.add(payload);
            shardsHit.add(manager.routeShard(key.getBytes(StandardCharsets.UTF_8)));
        }
        assertThat(shardsHit.size())
                .as("test inputs should land on multiple shards under N=4")
                .isGreaterThan(1);

        // Per-shard consumer — each shard's iterator returns only its own events, in order.
        int totalPerShard = 0;
        for (int s = 0; s < manager.currentShardCount(); s++) {
            int count = 0;
            for (Iterator<OndeEvent> it = manager.events(s); it.hasNext(); ) {
                it.next();
                count++;
            }
            totalPerShard += count;
        }
        assertThat(totalPerShard).isEqualTo(200);

        // Merged consumer — same total, payloads cover the entire write set.
        Set<String> seenPayloads = new HashSet<>();
        for (Iterator<OndeEvent> it = manager.events(); it.hasNext(); ) {
            OndeEvent e = it.next();
            seenPayloads.add(new String(e.payload(), StandardCharsets.UTF_8));
        }
        assertThat(seenPayloads).isEqualTo(writtenPayloads);
    }

    @Test
    @DisplayName(
            "hysteresis — back-to-back high-rate calls within cooldown don't grow more than once")
    void cooldownPreventsEagerScaling() throws Exception {
        AtomicLong now = new AtomicLong(0L);
        // Window 100ms, cooldown 5 simulated seconds — far longer than the test's clock advance.
        ShardManagerConfig cfg =
                testConfig(tmp, "payments", 50, 16, Duration.ofMillis(100), Duration.ofSeconds(5));
        manager = ShardManager.open(cfg, now::get);

        // Drive a sustained burst that would otherwise scale repeatedly.
        for (int sec = 0; sec < 3; sec++) {
            for (int i = 0; i < 1000; i++) {
                manager.write(
                        ("k-" + sec + "-" + i).getBytes(StandardCharsets.UTF_8),
                        "p".getBytes(StandardCharsets.UTF_8));
            }
            now.addAndGet(Duration.ofMillis(500).toNanos());
        }
        // With a 5s cooldown and only 1.5s of simulated time, exactly one scale event lands
        // (1 → 2). If hysteresis was missing we'd see 1 → 2 → 4 → 8 in this window.
        assertThat(manager.currentShardCount()).isEqualTo(2);
    }

    @Test
    @DisplayName("manager picks up an existing shard count published by a peer at open time")
    void respectsPeerPublishedCount() throws Exception {
        ShardCoordinator coord = new InMemoryShardCoordinator();
        // A peer already advanced this producer's count to 4.
        coord.tryAdvanceShardCount("payments", 1, 4);

        ShardManagerConfig cfg =
                new ShardManagerConfig(
                        tmp,
                        "payments",
                        new KeyManager().generateKeyPair(),
                        4L * 1024 * 1024,
                        FsyncMode.OS,
                        ProducerContext.DEFAULT_BATCH_SIZE,
                        /* initialShardCount */ 1,
                        /* maxShards */ 16,
                        /* scaleThresholdPerSec */ 100_000,
                        Duration.ofMillis(200),
                        Duration.ofMillis(100),
                        coord);
        manager = ShardManager.open(cfg);

        assertThat(manager.currentShardCount()).isEqualTo(4);
    }

    /** Helper — opinionated test config. */
    private static ShardManagerConfig testConfig(
            Path dir,
            String producerId,
            int scaleThresholdPerSec,
            int maxShards,
            Duration ewmaWindow,
            Duration cooldown) {
        return new ShardManagerConfig(
                dir,
                producerId,
                new KeyManager().generateKeyPair(),
                4L * 1024 * 1024, // 4 MiB segments — small but plenty for the test
                FsyncMode.OS, // skip per-write fsync for speed
                ProducerContext.DEFAULT_BATCH_SIZE,
                /* initialShardCount */ 1,
                maxShards,
                scaleThresholdPerSec,
                ewmaWindow,
                cooldown,
                new InMemoryShardCoordinator());
    }

    /** Suppress the "unused" warning on OndeSegment import — kept as a doc anchor. */
    @SuppressWarnings("unused")
    private static final Class<?> SEGMENT_HOOK = OndeSegment.class;
}
