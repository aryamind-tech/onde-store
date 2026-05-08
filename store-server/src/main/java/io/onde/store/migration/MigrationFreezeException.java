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
