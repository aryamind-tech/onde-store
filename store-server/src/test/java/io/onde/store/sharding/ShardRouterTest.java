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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.onde.store.internal.sharding.ShardRouter;
class ShardRouterTest {

    @Test
    @DisplayName("same event key always routes to the same shard for a fixed numShards")
    void deterministicRouting() {
        byte[] key = "account-12345".getBytes(StandardCharsets.UTF_8);
        int first = ShardRouter.route(key, 4);
        for (int i = 0; i < 1000; i++) {
            assertThat(ShardRouter.route(key, 4)).isEqualTo(first);
        }
        // Different keys may differ — at least some of these will not land on `first`.
        boolean sawDifferent = false;
        for (int i = 0; i < 32; i++) {
            int s = ShardRouter.route(("k-" + i).getBytes(StandardCharsets.UTF_8), 4);
            if (s != first) {
                sawDifferent = true;
                break;
            }
        }
        assertThat(sawDifferent)
                .as("32 distinct keys should not all route to the same shard under N=4")
                .isTrue();
    }

    @Test
    @DisplayName("routing returns an index in [0, numShards)")
    void inRange() {
        Random rng = new Random(0xC0FFEE);
        for (int trial = 0; trial < 1000; trial++) {
            byte[] key = new byte[16];
            rng.nextBytes(key);
            int s = ShardRouter.route(key, 16);
            assertThat(s).isBetween(0, 15);
        }
    }

    @Test
    @DisplayName("uniform-ish distribution: 10k random keys spread across 8 shards within ±20%")
    void distribution() {
        Random rng = new Random(0xBEEF);
        Map<Integer, Integer> counts = new HashMap<>();
        int total = 10_000;
        int numShards = 8;
        for (int i = 0; i < total; i++) {
            byte[] key = new byte[16];
            rng.nextBytes(key);
            int s = ShardRouter.route(key, numShards);
            counts.merge(s, 1, Integer::sum);
        }
        int expected = total / numShards;
        int low = (int) (expected * 0.8);
        int high = (int) (expected * 1.2);
        for (int s = 0; s < numShards; s++) {
            int c = counts.getOrDefault(s, 0);
            assertThat(c)
                    .as(
                            "shard %d should land within ±20%% of mean (%d–%d), got %d",
                            s, low, high, c)
                    .isBetween(low, high);
        }
    }

    @Test
    @DisplayName("numShards == 1 always routes to shard 0")
    void singleShardAlwaysZero() {
        for (int i = 0; i < 100; i++) {
            byte[] key = ("k" + i).getBytes(StandardCharsets.UTF_8);
            assertThat(ShardRouter.route(key, 1)).isZero();
        }
    }

    @Test
    @DisplayName("rejects non-positive numShards")
    void rejectsBadNumShards() {
        byte[] key = "x".getBytes();
        assertThatThrownBy(() -> ShardRouter.route(key, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ShardRouter.route(key, -3))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("empty key is accepted and routes deterministically")
    void emptyKey() {
        byte[] empty = new byte[0];
        int first = ShardRouter.route(empty, 4);
        for (int i = 0; i < 100; i++) {
            assertThat(ShardRouter.route(empty, 4)).isEqualTo(first);
        }
    }
}
