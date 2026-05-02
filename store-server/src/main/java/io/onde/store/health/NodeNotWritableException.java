/*
 * Copyright (c) 2026 The Onde Authors.
 * Licensed under the Business Source License 1.1.
 */
package io.onde.store.health;

/**
 * Thrown by {@link NodeHealthState#enforceWritable()} when the node has self-demoted out of {@link
 * NodeHealthState.Mode#OPERATIONAL} due to detected corruption or unrecoverable failure. Checked so
 * the append path surfaces it rather than turning into an {@code INTERNAL} error.
 *
 * <p>The spec mandates one-way demotion: a node that enters {@code READ_ONLY} or {@code FAILED}
 * cannot return to {@code OPERATIONAL} without process restart and operator inspection.
 */
public final class NodeNotWritableException extends Exception {

    private static final long serialVersionUID = 1L;

    public NodeNotWritableException(String message) {
        super(message);
    }

    public NodeNotWritableException(String message, Throwable cause) {
        super(message, cause);
    }
}
