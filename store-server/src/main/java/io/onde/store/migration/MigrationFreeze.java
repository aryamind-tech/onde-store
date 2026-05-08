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
package io.onde.store.migration;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Per-producer write-freeze flag for the migration protocol (T15, prompt 04.05).
 *
 * <p>When the source enters the {@link MigrationState#FREEZING} state it flips this guard to {@link
 * #freeze()}. Subsequent {@code Append} calls on the source's gRPC service short-circuit with
 * {@code Status.FAILED_PRECONDITION} carrying the message {@link
 * MigrationFreezeException#FREEZE_DETAIL}. In-flight writes drain naturally because the server's
 * single-writer lock around {@code producer.writeEvent} is held by the in-flight handler — once the
 * source acquires that lock for its own protocol work, no in-flight writes remain.
 *
 * <p>On {@link MigrationState#FAILED} (rollback) the source calls {@link #unfreeze()} and writes
 * resume. On {@link MigrationState#COMPLETE} the source remains frozen indefinitely; the node has
 * become a read-only replica.
 *
 * <h2>Threading</h2>
 *
 * <p>{@link AtomicBoolean} backing — {@link #isFrozen()} is lock-free on the hot append path so the
 * freeze check costs a single volatile read.
 */
public final class MigrationFreeze {

    private final AtomicBoolean frozen = new AtomicBoolean(false);

    /** Stop accepting writes. Idempotent — already-frozen calls are no-ops. */
    public void freeze() {
        frozen.set(true);
    }

    /** Resume accepting writes. Idempotent. */
    public void unfreeze() {
        frozen.set(false);
    }

    /** Cheap read for the per-append guard path. */
    public boolean isFrozen() {
        return frozen.get();
    }

    /**
     * Throw {@link MigrationFreezeException} if frozen. The append path catches this and surfaces
     * it as {@code Status.FAILED_PRECONDITION} to the producer.
     */
    public void enforceWritable() {
        if (frozen.get()) {
            throw new MigrationFreezeException();
        }
    }
}
