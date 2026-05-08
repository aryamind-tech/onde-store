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
package io.onde.store.health;

/**
 * Thrown by {@link DiskSpaceGuard#enforceWritable()} when disk usage has crossed the hard limit
 * (default 99% — T3 fault model). Checked exception so the append path is forced to surface it
 * rather than silently catching a {@link RuntimeException}.
 *
 * <p>The message format is operator-actionable: it includes the current usage ratio and the
 * remediation step (free space or provision more storage).
 */
public final class DiskFullException extends Exception {

    private static final long serialVersionUID = 1L;

    public DiskFullException(String message) {
        super(message);
    }

    public DiskFullException(String message, Throwable cause) {
        super(message, cause);
    }
}
