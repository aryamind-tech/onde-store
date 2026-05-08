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
package io.onde.store.detection;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.onde.store.coordination.ActiveSet;
import io.onde.store.coordination.ActiveSetManager;
import io.onde.store.replication.MultiBackupReplicationManager;
import java.util.Objects;
import java.util.function.IntSupplier;

/**
 * Cluster-level gauges for prompt 02.07's three-active-node deployment. Bound to a single {@link
 * MultiBackupReplicationManager} instance so each metric reflects the current state of the
 * manager's per-backup map.
 *
 * <ul>
 *   <li>{@code onde.cluster.healthy_backup_count} — count of backups whose {@link
 *       io.onde.store.replication.GracePeriodManager.State} is {@code HEALTHY}. Alert when this
 *       hits 0 (WRITE_BLOCKED is imminent).
 *   <li>{@code onde.cluster.active_backup_count} — total number of backups configured (any state).
 *   <li>{@code onde.cluster.replication_streams} — number of live replication streams the primary
 *       holds. Equals {@code active_backup_count} until per-backup multi-stream fan-out lands in a
 *       future prompt.
 * </ul>
 *
 * <p>All gauges are tagged with {@code node_id} so multi-node deployments can be filtered.
 */
public final class ClusterMetrics {

    private ClusterMetrics() {}

    public static void register(
            MeterRegistry registry, String nodeId, MultiBackupReplicationManager manager) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(manager, "manager");
        Tags tags = Tags.of("node_id", nodeId);

        Gauge.builder(
                        "onde.cluster.healthy_backup_count",
                        manager,
                        m -> (double) m.healthyBackupCount())
                .description(
                        "Backups currently in HEALTHY replication state. Alert when 0 — the"
                                + " cluster is one timeout away from WRITE_BLOCKED.")
                .tags(tags)
                .register(registry);

        Gauge.builder(
                        "onde.cluster.active_backup_count",
                        manager,
                        m -> (double) m.activeBackupCount())
                .description("Total backups in the fan-out (HEALTHY, DEGRADED or WRITE_BLOCKED).")
                .tags(tags)
                .register(registry);

        Gauge.builder(
                        "onde.cluster.replication_streams",
                        manager,
                        m -> (double) m.replicationStreamCount())
                .description("Open primary→backup replication streams.")
                .tags(tags)
                .register(registry);
    }

    /**
     * Active-set gauges (prompt 02.07b). Bound to a single {@link ActiveSetManager}.
     *
     * <ul>
     *   <li>{@code onde.cluster.active_set_generation} — monotonic counter; increments on every
     *       reconfiguration. Useful for change-detection in dashboards.
     *   <li>{@code onde.cluster.active_set_size} — total nodes in the active set (primary +
     *       backups). Alert when this equals {@code onde.cluster.minimum_replicas}; one more
     *       failure tips the cluster into WRITE_BLOCKED.
     *   <li>{@code onde.cluster.minimum_replicas} — configured floor. Constant unless the operator
     *       reconfigures.
     *   <li>{@code onde.cluster.fenced_nodes_count} — count of nodes locally observed to be in
     *       FENCED mode (sourced from the supplied {@link IntSupplier} so the caller decides what
     *       counts as fenced).
     * </ul>
     */
    public static void registerActiveSetGauges(
            MeterRegistry registry,
            String nodeId,
            ActiveSetManager activeSetManager,
            IntSupplier fencedNodesSupplier) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(activeSetManager, "activeSetManager");
        Objects.requireNonNull(fencedNodesSupplier, "fencedNodesSupplier");
        Tags tags = Tags.of("node_id", nodeId);

        Gauge.builder(
                        "onde.cluster.active_set_generation",
                        activeSetManager,
                        a -> generationOf(a.currentActiveSet()))
                .description(
                        "Monotonic counter incremented on every active-set reconfiguration"
                                + " (prompt 02.07b).")
                .tags(tags)
                .register(registry);

        Gauge.builder(
                        "onde.cluster.active_set_size",
                        activeSetManager,
                        a -> totalDisksOf(a.currentActiveSet()))
                .description(
                        "Total nodes in the active set (primary + backups). When this equals"
                                + " minimum_replicas, one more failure → WRITE_BLOCKED.")
                .tags(tags)
                .register(registry);

        Gauge.builder(
                        "onde.cluster.minimum_replicas",
                        activeSetManager,
                        a -> minReplicasOf(a.currentActiveSet()))
                .description("Configured minimum-replicas floor (invariant I-AS-2).")
                .tags(tags)
                .register(registry);

        Gauge.builder(
                        "onde.cluster.fenced_nodes_count",
                        fencedNodesSupplier,
                        s -> (double) s.getAsInt())
                .description("Nodes currently in FENCED mode awaiting operator re-add.")
                .tags(tags)
                .register(registry);
    }

    private static double generationOf(ActiveSet set) {
        return set == null ? 0.0 : (double) set.generation();
    }

    private static double totalDisksOf(ActiveSet set) {
        return set == null ? 0.0 : (double) set.totalDisks();
    }

    private static double minReplicasOf(ActiveSet set) {
        return set == null ? 0.0 : (double) set.minReplicas();
    }
}
