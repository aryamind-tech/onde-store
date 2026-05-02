/*
 * Copyright (c) 2026 The Onde Authors.
 * Licensed under the Business Source License 1.1.
 */
package io.onde.store.coordination;

/**
 * Thrown by {@link EtcdCoordinator} when an etcd RPC fails (timeout, connection refused, deadline
 * exceeded). Per T29 ("etcd is not on the critical path for failure detection") callers may decide
 * to proceed despite this — the canonical example is the primary's self-check, which lets writes
 * through when etcd is unreachable so that an etcd outage does not freeze the data plane.
 */
public final class EtcdUnavailableException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public EtcdUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
