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
package io.onde.store.replication;

import java.util.Collection;
import java.util.Map;

/**
 * Read-only status view over the multi-backup replication manager.
 *
 * <p>Public-API surface returned from {@link
 * io.onde.store.OndeNodeServer#multiBackup()}. Hides the mutable
 * {@code MultiBackupReplicationManager} implementation (which lives under
 * {@code io.onde.store.internal.replication}) from external callers — embedders
 * and observability code see only the counters and snapshot queries they need,
 * never the {@code addBackup}, {@code removeBackup}, or {@code replicateToAll}
 * mutations.
 *
 * <p>Resolution per PO.03 (D6 public-vs-internal classification): refactored
 * out of the implementation class so the previously-public {@code multiBackup()}
 * getter no longer exposes write-path mutation, topology mutation, or the
 * internal {@code ActiveSetManager} type.
 */
public interface MultiBackupStatus {

    /**
     * Count of backups currently considered healthy (heartbeating + within grace).
     */
    int healthyBackupCount();

    /**
     * Count of backups currently in the active set (eligible to receive replication writes).
     */
    int activeBackupCount();

    /**
     * Number of replication streams currently open to backups.
     */
    int replicationStreamCount();

    /**
     * Snapshot of every known backup's grace-period state, keyed by node id.
     */
    Map<String, GracePeriodManager.State> backupStates();

    /**
     * Identifiers of every backup currently registered with this manager.
     */
    Collection<String> backupNodeIds();

    /**
     * True if cluster-wide writes are blocked because too many backups have lost grace.
     */
    boolean isClusterWriteBlocked();

    /**
     * Cumulative count of successful active-set metadata writes since process start.
     */
    long metadataWriteSuccessCount();

    /**
     * Cumulative count of failed active-set metadata writes since process start.
     */
    long metadataWriteFailureCount();
}
