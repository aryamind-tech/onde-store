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
