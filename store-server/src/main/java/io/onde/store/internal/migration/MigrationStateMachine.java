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
package io.onde.store.internal.migration;

import io.onde.store.migration.MigrationState;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * State machine for the producer-migration protocol (T15, prompt 04.05).
 *
 * <p>Encapsulates the legal-transition table and CAS-style state advancement. Single-instance per
 * in-flight migration; the source's {@link MigrationOrchestrator} holds it. Tests can drive
 * transitions directly to verify rollback paths.
 *
 * <h2>Transition table</h2>
 *
 * <pre>
 *   IDLE          → FREEZING, FAILED
 *   FREEZING      → TRANSFERRING, FAILED
 *   TRANSFERRING  → VERIFYING, FAILED
 *   VERIFYING     → COMMITTING, FAILED
 *   COMMITTING    → COMPLETE, FAILED
 *   COMPLETE      → (terminal)
 *   FAILED        → (terminal)
 * </pre>
 *
 * <p>Any state except the terminals can transition to {@link MigrationState#FAILED} — that's the
 * rollback path, taken on any unexpected error or timeout.
 */
public final class MigrationStateMachine {

    private static final Map<MigrationState, Set<MigrationState>> TRANSITIONS;

    static {
        TRANSITIONS = new EnumMap<>(MigrationState.class);
        TRANSITIONS.put(
                MigrationState.IDLE, EnumSet.of(MigrationState.FREEZING, MigrationState.FAILED));
        TRANSITIONS.put(
                MigrationState.FREEZING,
                EnumSet.of(MigrationState.TRANSFERRING, MigrationState.FAILED));
        TRANSITIONS.put(
                MigrationState.TRANSFERRING,
                EnumSet.of(MigrationState.VERIFYING, MigrationState.FAILED));
        TRANSITIONS.put(
                MigrationState.VERIFYING,
                EnumSet.of(MigrationState.COMMITTING, MigrationState.FAILED));
        TRANSITIONS.put(
                MigrationState.COMMITTING,
                EnumSet.of(MigrationState.COMPLETE, MigrationState.FAILED));
        // Terminal states — no further transitions.
        TRANSITIONS.put(MigrationState.COMPLETE, EnumSet.noneOf(MigrationState.class));
        TRANSITIONS.put(MigrationState.FAILED, EnumSet.noneOf(MigrationState.class));
    }

    private final AtomicReference<MigrationState> state =
            new AtomicReference<>(MigrationState.IDLE);

    /** Current state. Volatile-read semantics. */
    public MigrationState current() {
        return state.get();
    }

    /** True iff the machine has reached a terminal state ({@code COMPLETE} or {@code FAILED}). */
    public boolean isTerminal() {
        MigrationState s = current();
        return s == MigrationState.COMPLETE || s == MigrationState.FAILED;
    }

    /**
     * Atomically transition from {@code expectedFrom} to {@code to}. Returns true on success; false
     * if the current state was not {@code expectedFrom} (caller can re-read and react).
     *
     * @throws IllegalStateException if {@code to} is not a legal next state from {@code
     *     expectedFrom}
     */
    public boolean transition(MigrationState expectedFrom, MigrationState to) {
        if (expectedFrom == null || to == null) {
            throw new IllegalArgumentException("transition states must be non-null");
        }
        Set<MigrationState> allowed = TRANSITIONS.get(expectedFrom);
        if (allowed == null || !allowed.contains(to)) {
            throw new IllegalStateException("illegal transition: " + expectedFrom + " → " + to);
        }
        return state.compareAndSet(expectedFrom, to);
    }

    /**
     * Force-fail the machine from whatever non-terminal state it's currently in. No-op if the
     * machine is already terminal. Used by the rollback path so callers don't have to enumerate the
     * from-state.
     */
    public void fail() {
        while (true) {
            MigrationState current = state.get();
            if (current == MigrationState.COMPLETE || current == MigrationState.FAILED) {
                return;
            }
            if (state.compareAndSet(current, MigrationState.FAILED)) {
                return;
            }
        }
    }
}
