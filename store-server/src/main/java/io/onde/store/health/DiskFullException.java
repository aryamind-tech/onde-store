/*
 * Copyright (c) 2026 The Onde Authors.
 * Licensed under the Business Source License 1.1.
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
