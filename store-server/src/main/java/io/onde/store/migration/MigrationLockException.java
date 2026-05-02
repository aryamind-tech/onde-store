/*
 * Copyright (c) 2026 The Onde Authors.
 * Licensed under the Business Source License 1.1.
 */
package io.onde.store.migration;

/**
 * Thrown when a migration cannot start because another migration is already in flight for the same
 * producer (T15, prompt 04.05). Surfaced via the {@code Migrate} stream as a {@code
 * MigrationProgress} with state {@code STATE_FAILED} and a clear "already in flight" detail message
 * — addresses the prompt's acceptance criterion: <em>"concurrent migration attempts — second one
 * rejected with clear error"</em>.
 */
public final class MigrationLockException extends RuntimeException {

    public MigrationLockException(String message) {
        super(message);
    }
}
