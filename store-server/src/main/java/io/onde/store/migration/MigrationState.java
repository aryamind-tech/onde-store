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

/**
 * Producer-migration state (T15, prompt 04.05). The state machine runs on the SOURCE node and
 * transitions through these states in response to local actions and target-side responses.
 *
 * <p>Valid transitions:
 *
 * <pre>
 *   IDLE → FREEZING → TRANSFERRING → VERIFYING → COMMITTING → COMPLETE
 *                                                          \→ FAILED  (rollback)
 *   FREEZING / TRANSFERRING / VERIFYING / COMMITTING → FAILED (any error → rollback)
 * </pre>
 *
 * <p>{@link #COMPLETE} and {@link #FAILED} are terminal — the state machine cannot transition out
 * of either. After {@link #FAILED}, the source restores normal operation by unfreezing writes (the
 * state object itself is discarded, not transitioned back to IDLE).
 */
public enum MigrationState {

    /** Normal operation on source node. No migration in flight. */
    IDLE,

    /**
     * Source has acquired the migration lock and stopped accepting writes. In-flight writes are
     * draining. Once the writer lock is held with no in-flight writers, transition to TRANSFERRING.
     */
    FREEZING,

    /**
     * Source is streaming segments + chain metadata to the target via the Transfer RPC. No new
     * writes accepted; reads continue.
     */
    TRANSFERRING,

    /**
     * Target is verifying the received state — chain walk, signature checks, head-hash match. The
     * source is waiting for a TransferResult.
     */
    VERIFYING,

    /**
     * Target has verified successfully and is attempting the etcd CAS to claim the primary role
     * (gen N → gen N+1, primary = target node id).
     */
    COMMITTING,

    /**
     * Target is the new primary; source is in READ_ONLY mode. The migration lock is released.
     * Terminal.
     */
    COMPLETE,

    /**
     * Migration aborted at any earlier state. Source is rolling back to normal operation: unfreeze
     * writes, release the migration lock, target discards any received state. Terminal.
     */
    FAILED
}
