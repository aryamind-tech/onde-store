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

import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.onde.store.internal.sharding.InMemoryShardCoordinator;
class InMemoryShardCoordinatorTest {

    @Test
    @DisplayName("currentShardCount returns 1 by default — every producer starts with one shard")
    void defaultsToOne() {
        InMemoryShardCoordinator c = new InMemoryShardCoordinator();
        assertThat(c.currentShardCount("payments")).isEqualTo(1);
    }

    @Test
    @DisplayName("tryAdvanceShardCount succeeds when expected matches; returns false on race")
    void casBehavior() {
        InMemoryShardCoordinator c = new InMemoryShardCoordinator();
        assertThat(c.tryAdvanceShardCount("p", 1, 2)).isTrue();
        assertThat(c.currentShardCount("p")).isEqualTo(2);
        // Stale CAS — expected=1 but stored=2 → false, no mutation.
        assertThat(c.tryAdvanceShardCount("p", 1, 4)).isFalse();
        assertThat(c.currentShardCount("p")).isEqualTo(2);
        // Fresh CAS continues from 2.
        assertThat(c.tryAdvanceShardCount("p", 2, 4)).isTrue();
        assertThat(c.currentShardCount("p")).isEqualTo(4);
    }

    @Test
    @DisplayName("rejects non-monotonic proposals")
    void rejectsBadAdvance() {
        InMemoryShardCoordinator c = new InMemoryShardCoordinator();
        assertThatThrownBy(() -> c.tryAdvanceShardCount("p", 1, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> c.tryAdvanceShardCount("p", 4, 2))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> c.tryAdvanceShardCount("p", 0, 2))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("watchShardCount fires on every successful advance")
    void watchFires() {
        InMemoryShardCoordinator c = new InMemoryShardCoordinator();
        AtomicInteger lastSeen = new AtomicInteger();
        AtomicInteger callCount = new AtomicInteger();
        c.watchShardCount(
                "p",
                next -> {
                    lastSeen.set(next);
                    callCount.incrementAndGet();
                });
        c.tryAdvanceShardCount("p", 1, 2);
        c.tryAdvanceShardCount("p", 2, 4);
        c.tryAdvanceShardCount("p", 1, 8); // race-loser — must NOT fire watch
        assertThat(callCount.get()).isEqualTo(2);
        assertThat(lastSeen.get()).isEqualTo(4);
    }

    @Test
    @DisplayName("closing a watch handle stops further callbacks")
    void watchClose() throws Exception {
        InMemoryShardCoordinator c = new InMemoryShardCoordinator();
        AtomicInteger callCount = new AtomicInteger();
        AutoCloseable handle = c.watchShardCount("p", n -> callCount.incrementAndGet());
        c.tryAdvanceShardCount("p", 1, 2);
        handle.close();
        c.tryAdvanceShardCount("p", 2, 4);
        assertThat(callCount.get()).isEqualTo(1);
    }
}
