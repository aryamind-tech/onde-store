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

import io.onde.store.internal.coordination.ActiveSet;
import io.onde.store.internal.coordination.ActiveSetManager;
import java.util.List;
import org.junit.jupiter.api.Test;

class ActiveSetMembershipCheckTest {

    private static final String PRODUCER = "payments";

    private static InMemoryCoordinationStore seededStore() {
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        store.compareAndSwapActiveSet(
                PRODUCER,
                0L,
                new ActiveSet(1L, "node-1", List.of("node-2", "node-3"), /* minReplicas */ 2));
        return store;
    }

    @Test
    void inSetWhenNodeIsPrimary() {
        InMemoryCoordinationStore store = seededStore();
        ActiveSetManager mgr = ActiveSetManager.open(store, PRODUCER);
        ActiveSetMembershipCheck check = ActiveSetMembershipCheck.create(mgr, "node-1");
        assertThat(check.verify()).isEqualTo(ActiveSetMembershipCheck.Outcome.IN_SET);
        assertThat(check.lastFencingDetail()).isEmpty();
    }

    @Test
    void inSetWhenNodeIsBackup() {
        InMemoryCoordinationStore store = seededStore();
        ActiveSetManager mgr = ActiveSetManager.open(store, PRODUCER);
        ActiveSetMembershipCheck check = ActiveSetMembershipCheck.create(mgr, "node-2");
        assertThat(check.verify()).isEqualTo(ActiveSetMembershipCheck.Outcome.IN_SET);
    }

    @Test
    void notInitializedWhenSetAbsent() {
        InMemoryCoordinationStore store = new InMemoryCoordinationStore();
        ActiveSetManager mgr = ActiveSetManager.open(store, PRODUCER);
        ActiveSetMembershipCheck check = ActiveSetMembershipCheck.create(mgr, "node-1");
        assertThat(check.verify()).isEqualTo(ActiveSetMembershipCheck.Outcome.NOT_INITIALIZED);
    }

    @Test
    void runningNodeDetectsActiveSetRemoval() {
        // Gap 1 acceptance: a running node must detect loss of active-set membership before
        // the next ack — not at next restart.
        InMemoryCoordinationStore store = seededStore();
        ActiveSetManager mgr = ActiveSetManager.open(store, PRODUCER);
        ActiveSetMembershipCheck check = ActiveSetMembershipCheck.create(mgr, "node-1");
        assertThat(check.verify()).isEqualTo(ActiveSetMembershipCheck.Outcome.IN_SET);

        // External CAS reconfig promotes node-2, removing node-1 from the set.
        assertThat(mgr.promoteToPrimary("node-2")).isTrue();

        // The watch updates the cache synchronously in the in-memory fake — so the very next
        // verify() on node-1 returns FENCED.
        assertThat(check.verify()).isEqualTo(ActiveSetMembershipCheck.Outcome.FENCED);
    }

    @Test
    void fencedErrorIsActionable() {
        // Gap 2 acceptance: FENCED detail must include reason, observed state, expected state,
        // and an operator action with a CLI command.
        InMemoryCoordinationStore store = seededStore();
        ActiveSetManager mgr = ActiveSetManager.open(store, PRODUCER);
        // node-7 is not in the active set at all.
        ActiveSetMembershipCheck check = ActiveSetMembershipCheck.create(mgr, "node-7");

        assertThat(check.verify()).isEqualTo(ActiveSetMembershipCheck.Outcome.FENCED);

        String detail = check.lastFencingDetail();
        assertThat(detail)
                .contains("FENCED")
                .contains("generation=1")
                .contains("primary=node-1")
                .contains("backups=[node-2, node-3]")
                .contains("Action:")
                .contains("onde cluster add-backup --node=node-7")
                .contains("node-7");
    }

    @Test
    void readsFromManagerCacheWithoutRoundTrip() {
        // The instance form must consult the manager's cached snapshot — the static helper is
        // the one that reads etcd. We verify by setting the store unavailable AFTER the manager
        // has cached the initial value: the instance check should still succeed.
        InMemoryCoordinationStore store = seededStore();
        ActiveSetManager mgr = ActiveSetManager.open(store, PRODUCER);
        ActiveSetMembershipCheck check = ActiveSetMembershipCheck.create(mgr, "node-1");
        store.setUnavailable(true);
        // Still IN_SET — the cache is fresh, no round-trip needed.
        assertThat(check.verify()).isEqualTo(ActiveSetMembershipCheck.Outcome.IN_SET);
    }
}
