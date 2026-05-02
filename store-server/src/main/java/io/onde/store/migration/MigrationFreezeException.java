/*
 * Copyright (c) 2026 The Onde Authors.
 * Licensed under the Business Source License 1.1.
 */
package io.onde.store.migration;

/**
 * Thrown by {@link MigrationFreeze#enforceWritable()} when the producer's source node has entered
 * the freeze phase of a migration (T15, prompt 04.05). Caught by the gRPC append handler and
 * surfaced as {@code Status.FAILED_PRECONDITION} with the canonical detail string {@link
 * #FREEZE_DETAIL} so SDKs can recognise the condition uniformly.
 */
public final class MigrationFreezeException extends RuntimeException {

    /** Canonical detail string returned to producers attempting writes during a migration. */
    public static final String FREEZE_DETAIL =
            "MIGRATION_FREEZE: producer is being migrated — retry against the new primary";

    public MigrationFreezeException() {
        super(FREEZE_DETAIL);
    }
}
