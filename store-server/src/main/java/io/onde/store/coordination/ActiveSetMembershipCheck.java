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

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import io.onde.store.internal.coordination.ActiveSet;
import io.onde.store.internal.coordination.ActiveSetManager;
/**
 * Self-fencing helper for prompt 02.07b. A node returning to the cluster after a crash MUST verify
 * that it is still in the etcd active set before resuming any traffic — otherwise it could rejoin
 * as a stale primary or accept replicated events that subsequent reconfigurations have moved past.
 *
 * <p><strong>Invoked from {@link io.onde.store.internal.OndeNodeServiceImpl#append} before every
 * write</strong> (alongside {@link PrimarySelfCheck}) so a node removed from the active set during
 * operation self-fences before its next ack — not at next restart. The {@link ActiveSetManager}'s
 * etcd watch keeps the cached active set fresh, so the per-append check is a local-memory
 * comparison with no etcd round-trip.
 *
 * <h2>Static helper for startup</h2>
 *
 * <p>{@link #verify(CoordinationStore, String, String)} reads etcd directly — useful at startup
 * before an {@link ActiveSetManager} is wired. After startup, prefer the instance form {@link
 * #create(ActiveSetManager, String)} which avoids the round-trip.
 *
 * <p>A node escapes FENCED mode only via an explicit operator action (the {@code onde cluster
 * add-backup} CLI, which calls {@link ActiveSetManager#addBackupToActiveSet} and increments the
 * active-set generation — invariant I-AS-3).
 */
public final class ActiveSetMembershipCheck {

    private final ActiveSetManager manager;
    private final String nodeId;

    /**
     * Operator-actionable detail describing the most recent {@link Outcome#FENCED} or {@link
     * Outcome#NOT_INITIALIZED} result. Empty string when the last outcome was IN_SET.
     */
    private final AtomicReference<String> lastFencingDetail = new AtomicReference<>("");

    private ActiveSetMembershipCheck(ActiveSetManager manager, String nodeId) {
        this.manager = manager;
        this.nodeId = nodeId;
    }

    /**
     * Build a per-append membership check bound to {@code manager} for {@code nodeId}. Subsequent
     * {@link #verify()} calls consult the manager's cached active set (kept fresh by its etcd
     * watch) — there is no etcd round-trip on the hot path.
     */
    public static ActiveSetMembershipCheck create(ActiveSetManager manager, String nodeId) {
        Objects.requireNonNull(manager, "manager");
        Objects.requireNonNull(nodeId, "nodeId");
        return new ActiveSetMembershipCheck(manager, nodeId);
    }

    /**
     * Outcome of {@link #verify()} or the static {@link #verify(CoordinationStore, String,
     * String)}.
     */
    public enum Outcome {
        /** The node is the current primary or one of the active backups. Resume normally. */
        IN_SET,
        /**
         * The active set has not been initialised in etcd yet. The caller may still be in cluster
         * bootstrap; treat as IN_SET only if the bootstrap path is responsible for initialising the
         * set.
         */
        NOT_INITIALIZED,
        /**
         * The active set exists but does not contain this node — a previous reconfiguration removed
         * it. The node MUST refuse traffic until the operator re-adds it.
         */
        FENCED
    }

    /**
     * Per-append check against the cached active set. The {@link ActiveSetManager}'s etcd watch
     * keeps the cache fresh, so a runtime reconfiguration that excludes this node is observed
     * before the next ack.
     */
    public Outcome verify() {
        ActiveSet snapshot = manager.currentActiveSet();
        if (snapshot == null) {
            String detail =
                    "FENCED: active set has not been initialised in etcd. Observed: no record."
                            + " Expected: this node ("
                            + nodeId
                            + ") in the set. Action: bootstrap the cluster or run 'onde cluster"
                            + " add-backup --node="
                            + nodeId
                            + "'.";
            lastFencingDetail.set(detail);
            return Outcome.NOT_INITIALIZED;
        }
        if (snapshot.contains(nodeId)) {
            lastFencingDetail.set("");
            return Outcome.IN_SET;
        }
        String detail =
                "FENCED: node "
                        + nodeId
                        + " is not in the current active set. Observed: generation="
                        + snapshot.generation()
                        + ", primary="
                        + snapshot.primary()
                        + ", backups="
                        + snapshot.backups()
                        + ". Expected: this node ("
                        + nodeId
                        + ") to be primary or in the backup list. Action: run 'onde cluster"
                        + " status' to inspect the cluster; run 'onde cluster add-backup"
                        + " --node="
                        + nodeId
                        + "' to re-admit if appropriate.";
        lastFencingDetail.set(detail);
        return Outcome.FENCED;
    }

    /**
     * Operator-actionable detail for the most recent {@link Outcome#FENCED} or {@link
     * Outcome#NOT_INITIALIZED} result. Empty string when the last outcome was IN_SET.
     */
    public String lastFencingDetail() {
        return lastFencingDetail.get();
    }

    public String nodeId() {
        return nodeId;
    }

    /**
     * Static helper for one-shot startup checks: read the current active set directly from etcd
     * (incurring a round-trip) and report whether {@code nodeId} is in it. After startup prefer
     * {@link #create(ActiveSetManager, String)} + {@link #verify()}.
     */
    public static Outcome verify(CoordinationStore coordinator, String producerId, String nodeId) {
        Objects.requireNonNull(coordinator, "coordinator");
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(nodeId, "nodeId");
        Optional<ActiveSet> set = coordinator.getActiveSet(producerId);
        return set.map(activeSet -> activeSet.contains(nodeId) ? Outcome.IN_SET : Outcome.FENCED)
                .orElse(Outcome.NOT_INITIALIZED);
    }
}
