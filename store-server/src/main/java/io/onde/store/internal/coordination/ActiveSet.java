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

import io.onde.proto.coordination.ActiveSetRecord;
import java.util.List;
import java.util.Objects;

/**
 * In-memory mirror of {@link ActiveSetRecord} (prompt 02.07b). Records the cluster's current active
 * set: the primary, the list of active backups, the minimum-replicas floor, and a
 * monotonically-increasing generation counter that fences stale writers via etcd CAS (invariant
 * I-AS-3).
 *
 * <p>Per invariant I-AS-1, a REGIONAL ack means the event is on every node in this set, where this
 * set is committed in etcd <strong>before</strong> the ack semantics relax. That is the machinery
 * that distinguishes active-set reconfiguration from quorum (T23 anti-pattern).
 */
public record ActiveSet(long generation, String primary, List<String> backups, int minReplicas) {

    public ActiveSet {
        Objects.requireNonNull(primary, "primary");
        backups = List.copyOf(Objects.requireNonNull(backups, "backups"));
        if (generation < 0) {
            throw new IllegalArgumentException("generation must be non-negative: " + generation);
        }
        if (minReplicas < 2) {
            throw new IllegalArgumentException(
                    "minReplicas must be ≥ 2 (primary + at least one backup). Single-replica"
                            + " clusters violate invariant I-AS-2 — there is no honest REGIONAL"
                            + " durability without a peer to ack the write. Got: "
                            + minReplicas);
        }
        if (backups.contains(primary)) {
            throw new IllegalArgumentException(
                    "primary " + primary + " must not also be in the backup list " + backups);
        }
    }

    /** primary + len(backups) — total nodes serving the producer in this generation. */
    public int totalDisks() {
        return 1 + backups.size();
    }

    /**
     * True iff removing the failing replica would still leave us at or above {@link #minReplicas}.
     */
    public boolean meetsMinimumFloor() {
        return totalDisks() >= minReplicas;
    }

    /** True iff {@code nodeId} is the primary or one of the active backups. */
    public boolean contains(String nodeId) {
        return primary.equals(nodeId) || backups.contains(nodeId);
    }

    /** Decode the on-the-wire representation. */
    public static ActiveSet fromProto(ActiveSetRecord proto) {
        Objects.requireNonNull(proto, "proto");
        return new ActiveSet(
                proto.getGeneration(),
                proto.getPrimary(),
                proto.getBackupsList(),
                proto.getMinReplicas());
    }

    /** Encode for storage in etcd. */
    public ActiveSetRecord toProto() {
        return ActiveSetRecord.newBuilder()
                .setGeneration(generation)
                .setPrimary(primary)
                .addAllBackups(backups)
                .setMinReplicas(minReplicas)
                .build();
    }
}
