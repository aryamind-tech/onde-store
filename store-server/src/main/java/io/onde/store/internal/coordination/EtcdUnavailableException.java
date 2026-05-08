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
package io.onde.store.internal.coordination;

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
