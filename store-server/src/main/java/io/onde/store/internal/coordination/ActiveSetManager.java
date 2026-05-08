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
package io.onde.store.internal.coordination;

import io.onde.store.coordination.CoordinationStore;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Owns the local view of the cluster's {@link ActiveSet} and drives reconfiguration when a backup
 * permanently fails or an operator re-adds one (prompt 02.07b). Every mutation is an etcd CAS keyed
 * on the current generation — invariant I-AS-3, atomic and fenced.
 *
 * <h2>Reconfiguration semantics</h2>
 *
 * <ul>
 *   <li>{@link #removeBackupFromActiveSet} — called by the per-backup grace-period-expired hook.
 *       Refuses to drop the cluster below {@link ActiveSet#minReplicas()} (invariant I-AS-2): on
 *       floor breach the call returns {@code false} and the caller transitions the cluster to
 *       WRITE_BLOCKED instead.
 *   <li>{@link #addBackupToActiveSet} — called by the operator CLI (or test code). Idempotent when
 *       the node is already in the set.
 * </ul>
 *
 * <h2>Watch propagation</h2>
 *
 * <p>The manager opens a watch on {@code /onde/cluster/active-set/{producerId}} during {@link
 * #open}. Any mutation by another node is reflected in {@link #currentActiveSet()} and broadcast to
 * the listeners registered via {@link #onActiveSetChange}. Listeners run on the etcd watch
 * dispatcher (a virtual-thread pool) — they must not block the caller thread.
 */
public final class ActiveSetManager implements AutoCloseable {

    /** Bounded retry budget for the read-CAS loop. Membership churn is glacial in practice. */
    private static final int CAS_RETRY_LIMIT = 16;

    private final CoordinationStore coordinator;
    private final String producerId;
    private final AtomicReference<ActiveSet> current = new AtomicReference<>();
    private final List<Consumer<ActiveSet>> changeListeners = new CopyOnWriteArrayList<>();
    private final AutoCloseable watchHandle;
    private volatile boolean closed;

    private ActiveSetManager(
            CoordinationStore coordinator,
            String producerId,
            ActiveSet initial,
            AutoCloseable watchHandle) {
        this.coordinator = coordinator;
        this.producerId = producerId;
        this.current.set(initial);
        this.watchHandle = watchHandle;
    }

    /**
     * Open a manager bound to {@code producerId} on {@code coordinator}. The current active set (if
     * any) is read once, cached, and refreshed automatically via an etcd watch.
     */
    public static ActiveSetManager open(CoordinationStore coordinator, String producerId) {
        Objects.requireNonNull(coordinator, "coordinator");
        Objects.requireNonNull(producerId, "producerId");
        ActiveSet initial = coordinator.getActiveSet(producerId).orElse(null);
        AtomicReference<ActiveSetManager> selfRef = new AtomicReference<>();
        AutoCloseable watch =
                coordinator.watchActiveSet(
                        producerId,
                        snapshot -> {
                            ActiveSetManager self = selfRef.get();
                            if (self != null && !self.closed) {
                                self.current.set(snapshot);
                                self.fireChangeListeners(snapshot);
                            }
                        });
        ActiveSetManager mgr = new ActiveSetManager(coordinator, producerId, initial, watch);
        selfRef.set(mgr);
        return mgr;
    }

    /** Latest known active set. May be {@code null} if no set has ever been initialised. */
    public ActiveSet currentActiveSet() {
        return current.get();
    }

    /** The producer this manager is bound to. */
    public String producerId() {
        return producerId;
    }

    /**
     * Subscribe to active-set mutations. Listeners fire after the new value has been applied
     * locally. Idempotent registration is the caller's responsibility.
     */
    public void onActiveSetChange(Consumer<ActiveSet> listener) {
        changeListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /**
     * Initialise the active set if absent. Returns the freshly-installed set or the existing one if
     * another node beat us to it. Used during cluster bootstrap.
     */
    public ActiveSet initializeIfAbsent(String primary, List<String> backups, int minReplicas) {
        Objects.requireNonNull(primary, "primary");
        Objects.requireNonNull(backups, "backups");
        ActiveSet existing = coordinator.getActiveSet(producerId).orElse(null);
        if (existing != null) {
            current.set(existing);
            return existing;
        }
        ActiveSet seed = new ActiveSet(1L, primary, backups, minReplicas);
        if (coordinator.compareAndSwapActiveSet(producerId, 0L, seed)) {
            current.set(seed);
            return seed;
        }
        ActiveSet afterRace = coordinator.getActiveSet(producerId).orElseThrow();
        current.set(afterRace);
        return afterRace;
    }

    /**
     * Atomically remove {@code failedNodeId} from the active set. Returns {@code true} on success
     * (or vacuously, when the node is already absent). Returns {@code false} when:
     *
     * <ul>
     *   <li>the active set has not been initialised
     *   <li>removing the node would breach {@link ActiveSet#minReplicas()} — invariant I-AS-2
     *   <li>the manager is closed
     * </ul>
     */
    public boolean removeBackupFromActiveSet(String failedNodeId) {
        Objects.requireNonNull(failedNodeId, "failedNodeId");
        if (closed) {
            return false;
        }
        for (int attempt = 0; attempt < CAS_RETRY_LIMIT; attempt++) {
            ActiveSet snapshot = coordinator.getActiveSet(producerId).orElse(null);
            if (snapshot == null) {
                return false;
            }
            if (!snapshot.backups().contains(failedNodeId)) {
                // Already absent — vacuous success.
                current.set(snapshot);
                return true;
            }
            List<String> newBackups = new ArrayList<>(snapshot.backups());
            newBackups.remove(failedNodeId);
            int newTotal = 1 + newBackups.size();
            if (newTotal < snapshot.minReplicas()) {
                // Floor breach — caller must escalate to WRITE_BLOCKED.
                return false;
            }
            ActiveSet next =
                    new ActiveSet(
                            snapshot.generation() + 1,
                            snapshot.primary(),
                            newBackups,
                            snapshot.minReplicas());
            if (coordinator.compareAndSwapActiveSet(producerId, snapshot.generation(), next)) {
                current.set(next);
                fireChangeListeners(next);
                return true;
            }
            // CAS lost — re-read and retry.
        }
        return false;
    }

    /**
     * Atomically add {@code nodeId} to the active set as a backup. Idempotent. Used by the
     * operator-driven add-backup workflow.
     */
    public boolean addBackupToActiveSet(String nodeId) {
        Objects.requireNonNull(nodeId, "nodeId");
        if (closed) {
            return false;
        }
        for (int attempt = 0; attempt < CAS_RETRY_LIMIT; attempt++) {
            ActiveSet snapshot = coordinator.getActiveSet(producerId).orElse(null);
            if (snapshot == null) {
                return false;
            }
            if (snapshot.contains(nodeId)) {
                current.set(snapshot);
                return true;
            }
            // Order-stable, deduplicated insertion at the tail.
            LinkedHashSet<String> set = new LinkedHashSet<>(snapshot.backups());
            set.add(nodeId);
            ActiveSet next =
                    new ActiveSet(
                            snapshot.generation() + 1,
                            snapshot.primary(),
                            new ArrayList<>(set),
                            snapshot.minReplicas());
            if (coordinator.compareAndSwapActiveSet(producerId, snapshot.generation(), next)) {
                current.set(next);
                fireChangeListeners(next);
                return true;
            }
        }
        return false;
    }

    /**
     * Atomically promote a new primary, moving the previous primary out of the set entirely (the
     * caller is responsible for re-adding it as a backup if desired). Used by the cluster-aware
     * promotion callback.
     */
    public boolean promoteToPrimary(String newPrimaryId) {
        Objects.requireNonNull(newPrimaryId, "newPrimaryId");
        if (closed) {
            return false;
        }
        for (int attempt = 0; attempt < CAS_RETRY_LIMIT; attempt++) {
            ActiveSet snapshot = coordinator.getActiveSet(producerId).orElse(null);
            if (snapshot == null) {
                return false;
            }
            if (snapshot.primary().equals(newPrimaryId)) {
                current.set(snapshot);
                return true;
            }
            List<String> newBackups = new ArrayList<>(snapshot.backups());
            newBackups.remove(newPrimaryId);
            ActiveSet next =
                    new ActiveSet(
                            snapshot.generation() + 1,
                            newPrimaryId,
                            newBackups,
                            snapshot.minReplicas());
            if (coordinator.compareAndSwapActiveSet(producerId, snapshot.generation(), next)) {
                current.set(next);
                fireChangeListeners(next);
                return true;
            }
        }
        return false;
    }

    private void fireChangeListeners(ActiveSet snapshot) {
        for (Consumer<ActiveSet> l : changeListeners) {
            try {
                l.accept(snapshot);
            } catch (RuntimeException ignored) {
                // listener errors are not the manager's problem
            }
        }
    }

    @Override
    public void close() {
        closed = true;
        if (watchHandle != null) {
            try {
                watchHandle.close();
            } catch (Exception ignored) {
                // best-effort
            }
        }
        changeListeners.clear();
    }
}
