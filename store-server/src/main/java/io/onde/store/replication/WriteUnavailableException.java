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
package io.onde.store.replication;

import java.io.IOException;

/**
 * Thrown by the primary's append handler once the DEGRADED grace period has expired and the primary
 * transitions to {@code WRITE_BLOCKED} (T6 §11.1, T5 §10.3). The contract: subsequent writes
 * <strong>must</strong> fail loudly rather than silently degrade — invariant I1.
 *
 * <p>Distinct from a generic {@link IOException} so the gRPC layer can map it to {@code
 * Status.UNAVAILABLE} with a clear description ("backup unreachable past grace period").
 */
public final class WriteUnavailableException extends IOException {

    private static final long serialVersionUID = 1L;

    public WriteUnavailableException(String message) {
        super(message);
    }

    public WriteUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
