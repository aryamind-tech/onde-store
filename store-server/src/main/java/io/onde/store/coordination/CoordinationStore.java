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

import io.onde.proto.coordination.PrimaryRecord;
import io.onde.store.internal.coordination.ActiveSet;
import io.onde.store.internal.coordination.BackupPromoter;
import io.onde.store.internal.coordination.EtcdCoordinator;
import io.onde.store.internal.coordination.EtcdUnavailableException;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Abstract coordination store — the surface that {@link PrimarySelfCheck}, {@link BackupPromoter},
 * and the multi-backup cluster wiring (T6 §11.1, prompt 02.07) actually need. {@link
 * EtcdCoordinator} is the production implementation; tests can wire an in-memory fake (see {@code
 * InMemoryCoordinationStore} in the test sources) without spinning up a real etcd container.
 *
 * <h2>Three address spaces</h2>
 *
 * <ul>
 *   <li><strong>Primary record</strong>: {@code /onde/producers/{producerId}/primary} → {@code
 *       PrimaryRecord{nodeId, generation}}. Mutated by atomic CAS via {@link #tryBecomePrimary},
 *       the mechanism behind invariant I4 (no double primary per shard).
 *   <li><strong>Backup membership</strong>: {@code /onde/cluster/backups/{producerId}} → JSON array
 *       of nodeIds currently serving as backups for that producer (see prompt 02.07).
 *   <li><strong>Node endpoints</strong>: {@code /onde/cluster/nodes/{nodeId}} → endpoint string
 *       (e.g. {@code "127.0.0.1:7000"}) so a freshly-promoted primary can dial the remaining
 *       backups without static configuration.
 * </ul>
 */
public interface CoordinationStore {

    // -------------------------------------------------------------------------
    // Primary election (existing)
    // -------------------------------------------------------------------------

    /**
     * Atomically claim primary ownership iff the stored generation equals {@code
     * expectedGeneration}.
     *
     * @return {@code true} on success, {@code false} if the current generation differs
     * @throws EtcdUnavailableException if the store is unreachable
     */
    boolean tryBecomePrimary(
            String producerId, long expectedGeneration, long newGeneration, String thisNodeId);

    /** Read the current primary record. */
    Optional<PrimaryRecord> getCurrentPrimary(String producerId);

    /** Convenience wrapper — returns 0 when no primary has been elected yet. */
    default long getCurrentGeneration(String producerId) {
        return getCurrentPrimary(producerId).map(PrimaryRecord::getGeneration).orElse(0L);
    }

    // -------------------------------------------------------------------------
    // Backup membership (prompt 02.07)
    // -------------------------------------------------------------------------

    /**
     * Add {@code nodeId} to the backup list for {@code producerId} atomically. No-op if the id is
     * already in the list (set semantics).
     */
    default void registerBackup(String producerId, String nodeId) {
        throw new UnsupportedOperationException("registerBackup not implemented");
    }

    /**
     * Remove {@code nodeId} from the backup list for {@code producerId} atomically. No-op if the id
     * is not currently in the list.
     */
    default void deregisterBackup(String producerId, String nodeId) {
        throw new UnsupportedOperationException("deregisterBackup not implemented");
    }

    /** Current backup list for {@code producerId} in insertion order; empty if unset. */
    default List<String> listBackups(String producerId) {
        throw new UnsupportedOperationException("listBackups not implemented");
    }

    /**
     * Watch the backup list for {@code producerId}. {@code onChange} is invoked once per mutation
     * with the new full list. The returned {@link AutoCloseable} cancels the watch.
     */
    default AutoCloseable watchBackups(String producerId, Consumer<List<String>> onChange) {
        throw new UnsupportedOperationException("watchBackups not implemented");
    }

    /**
     * Watch the primary record for {@code producerId}. {@code onChange} is invoked once per
     * mutation with the new record. The returned {@link AutoCloseable} cancels the watch.
     */
    default AutoCloseable watchPrimary(String producerId, Consumer<PrimaryRecord> onChange) {
        throw new UnsupportedOperationException("watchPrimary not implemented");
    }

    // -------------------------------------------------------------------------
    // Node endpoints (prompt 02.07)
    // -------------------------------------------------------------------------

    /** Publish this node's endpoint so peers can dial it. Idempotent — last write wins. */
    default void registerNodeEndpoint(String nodeId, String endpoint) {
        throw new UnsupportedOperationException("registerNodeEndpoint not implemented");
    }

    /** Look up an endpoint previously registered by {@link #registerNodeEndpoint}. */
    default Optional<String> getNodeEndpoint(String nodeId) {
        throw new UnsupportedOperationException("getNodeEndpoint not implemented");
    }

    // -------------------------------------------------------------------------
    // Active set (prompt 02.07b)
    // -------------------------------------------------------------------------

    /**
     * Read the current {@link ActiveSet} for {@code producerId}, or {@link Optional#empty()} if
     * none has been initialised yet.
     */
    default Optional<ActiveSet> getActiveSet(String producerId) {
        throw new UnsupportedOperationException("getActiveSet not implemented");
    }

    /**
     * Atomically replace the active set iff the stored generation equals {@code
     * expectedGeneration}. Returns {@code true} on success; {@code false} if another
     * reconfiguration raced ahead. Per invariant I-AS-3, plain puts are never allowed —
     * <em>every</em> mutation must go through this CAS so the generation counter fences stale
     * writers.
     *
     * <p>{@code expectedGeneration == 0} matches the absent-key case (initial bootstrap).
     */
    default boolean compareAndSwapActiveSet(
            String producerId, long expectedGeneration, ActiveSet next) {
        throw new UnsupportedOperationException("compareAndSwapActiveSet not implemented");
    }

    /**
     * Watch the active set for {@code producerId}. {@code onChange} fires once per mutation with
     * the new full record. The returned {@link AutoCloseable} cancels the watch.
     */
    default AutoCloseable watchActiveSet(String producerId, Consumer<ActiveSet> onChange) {
        throw new UnsupportedOperationException("watchActiveSet not implemented");
    }

    // -------------------------------------------------------------------------
    // Migration lock (prompt 04.05) — one in-flight migration per producer
    // -------------------------------------------------------------------------

    /**
     * Try to acquire an exclusive migration lock for {@code producerId}. Returns the lock token (an
     * opaque string the caller passes to {@link #releaseMigrationLock}) on success, or {@link
     * Optional#empty()} if another node already holds the lock.
     *
     * <p>Stored at {@code /onde/migrations/{producerId}}. Production implementations attach an etcd
     * lease so the lock auto-expires if the holder crashes; in-memory implementations rely on
     * explicit {@link #releaseMigrationLock} calls.
     *
     * @param producerId the producer being migrated
     * @param holderNodeId node id requesting the lock — recorded in the lock value for diagnostics
     * @param ttl lock lease — production sets a lease with this TTL; in-memory ignores
     */
    default Optional<String> tryAcquireMigrationLock(
            String producerId, String holderNodeId, java.time.Duration ttl) {
        throw new UnsupportedOperationException("tryAcquireMigrationLock not implemented");
    }

    /**
     * Release a previously-acquired migration lock. No-op if the lock has already expired or was
     * acquired by a different node.
     */
    default void releaseMigrationLock(String producerId, String lockToken) {
        throw new UnsupportedOperationException("releaseMigrationLock not implemented");
    }

    /**
     * Look up the current migration lock holder for {@code producerId}, if any. Used by the
     * source's pre-flight check so a CLI invocation that races with another migration receives a
     * clear "already in flight" error rather than a generic CAS failure.
     */
    default Optional<String> currentMigrationLockHolder(String producerId) {
        throw new UnsupportedOperationException("currentMigrationLockHolder not implemented");
    }
}
