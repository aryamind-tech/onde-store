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

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class PrimarySelfCheckTest {

    private static final String PRODUCER = "payments";

    @Test
    void okWhenGenerationMatches() {
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        assertThat(store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-A")).isTrue();
        PrimarySelfCheck check = PrimarySelfCheck.create(store, PRODUCER, "node-A", 1L);
        assertThat(check.verify()).isEqualTo(PrimarySelfCheck.Outcome.OK);
    }

    @Test
    void fencedWhenGenerationHasMovedForward() {
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        assertThat(store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-A")).isTrue();
        // Backup promoted while old primary was offline.
        assertThat(store.tryBecomePrimary(PRODUCER, 1L, 2L, "node-B")).isTrue();
        // Old primary still thinks it owns generation 1.
        PrimarySelfCheck check = PrimarySelfCheck.create(store, PRODUCER, "node-A", 1L);
        assertThat(check.verify()).isEqualTo(PrimarySelfCheck.Outcome.FENCED);
    }

    @Test
    void fencedWhenSomebodyElseHasOurGeneration() {
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        assertThat(store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-B")).isTrue();
        // We claim to be node-A at generation 1, but etcd says node-B is at generation 1.
        PrimarySelfCheck check = PrimarySelfCheck.create(store, PRODUCER, "node-A", 1L);
        assertThat(check.verify()).isEqualTo(PrimarySelfCheck.Outcome.FENCED);
    }

    @Test
    void fencedWhenNoPrimaryRecord() {
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        // Store is empty — never elected.
        PrimarySelfCheck check = PrimarySelfCheck.create(store, PRODUCER, "node-A", 1L);
        assertThat(check.verify()).isEqualTo(PrimarySelfCheck.Outcome.FENCED);
    }

    @Test
    void etcdUnavailablePassesThePolicyCheck() {
        // Per T29: data plane must not freeze on etcd outages.
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        assertThat(store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-A")).isTrue();
        store.setUnavailable(true);
        PrimarySelfCheck check = PrimarySelfCheck.create(store, PRODUCER, "node-A", 1L);
        assertThat(check.verify()).isEqualTo(PrimarySelfCheck.Outcome.ETCD_UNAVAILABLE);
    }

    @Test
    void cachesResultsToReduceEtcdLoad() {
        // Verify that consecutive verify() calls within the cache TTL only hit etcd once.
        AtomicReference<Instant> nowRef =
                new AtomicReference<>(Instant.parse("2026-01-01T00:00:00Z"));
        CountingStore counting = new CountingStore();
        counting.tryBecomePrimary(PRODUCER, 0L, 1L, "node-A");
        counting.resetCount();
        PrimarySelfCheck check =
                new PrimarySelfCheck(
                        counting, PRODUCER, "node-A", 1L, Duration.ofMillis(200), nowRef::get);
        assertThat(check.verify()).isEqualTo(PrimarySelfCheck.Outcome.OK);
        assertThat(check.verify()).isEqualTo(PrimarySelfCheck.Outcome.OK);
        assertThat(check.verify()).isEqualTo(PrimarySelfCheck.Outcome.OK);
        assertThat(counting.callCount()).as("3 verify calls within TTL → 1 etcd read").isEqualTo(1);

        // After TTL expires, the next verify should hit etcd again.
        nowRef.set(nowRef.get().plus(Duration.ofMillis(300)));
        assertThat(check.verify()).isEqualTo(PrimarySelfCheck.Outcome.OK);
        assertThat(counting.callCount()).isEqualTo(2);
    }

    @Test
    void invalidateForcesNextLookupToHitStore() {
        AtomicReference<Instant> nowRef =
                new AtomicReference<>(Instant.parse("2026-01-01T00:00:00Z"));
        CountingStore counting = new CountingStore();
        counting.tryBecomePrimary(PRODUCER, 0L, 1L, "node-A");
        counting.resetCount();
        PrimarySelfCheck check =
                new PrimarySelfCheck(
                        counting, PRODUCER, "node-A", 1L, Duration.ofMillis(200), nowRef::get);
        check.verify();
        check.verify();
        assertThat(counting.callCount()).isEqualTo(1);
        check.invalidate();
        check.verify();
        assertThat(counting.callCount()).isEqualTo(2);
    }

    @Test
    void fencedErrorIsActionable() {
        // Gap 2 acceptance: FENCED detail must include observed generation + node, expected
        // generation + node, and an operator action.
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        assertThat(store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-A")).isTrue();
        // node-B promotes, advancing the generation.
        assertThat(store.tryBecomePrimary(PRODUCER, 1L, 2L, "node-B")).isTrue();
        PrimarySelfCheck check = PrimarySelfCheck.create(store, PRODUCER, "node-A", 1L);

        assertThat(check.verify()).isEqualTo(PrimarySelfCheck.Outcome.FENCED);

        String detail = check.lastFencingDetail();
        assertThat(detail)
                .contains("FENCED")
                .contains("generation=2")
                .contains("node=node-B")
                .contains("Expected: generation=1")
                .contains("node=node-A")
                .contains("Action:")
                .contains("onde cluster add-backup --node=node-A");
    }

    @Test
    void fencingDetailClearedOnOk() {
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        assertThat(store.tryBecomePrimary(PRODUCER, 0L, 1L, "node-A")).isTrue();
        PrimarySelfCheck check = PrimarySelfCheck.create(store, PRODUCER, "node-A", 1L);
        assertThat(check.verify()).isEqualTo(PrimarySelfCheck.Outcome.OK);
        assertThat(check.lastFencingDetail()).isEmpty();
    }

    /** Test double that counts how many times {@code getCurrentPrimary} is invoked. */
    private static final class CountingStore extends InMemoryCoordinationStore {
        private int reads;

        @Override
        public java.util.Optional<io.onde.proto.coordination.PrimaryRecord> getCurrentPrimary(
                String producerId) {
            reads++;
            return super.getCurrentPrimary(producerId);
        }

        int callCount() {
            return reads;
        }

        void resetCount() {
            reads = 0;
        }
    }
}
