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
package io.onde.store.cas;

/**
 * Wraps any underlying {@code RocksDBException} the {@link CasStore} cannot recover from
 * internally. CAS contention is reported as a {@code false} return value, not as this exception —
 * this is reserved for true storage failures (I/O error, corrupted database, exhausted file
 * descriptors).
 */
public final class CasStoreException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public CasStoreException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * Convenience constructor for storage corruption that surfaces without an underlying {@code
     * RocksDBException} — e.g. an unexpected on-disk value layout discovered during read.
     */
    public CasStoreException(String message) {
        super(message);
    }
}
