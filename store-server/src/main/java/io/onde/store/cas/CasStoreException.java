/*
 * Copyright (c) 2026 The Onde Authors.
 * Licensed under the Business Source License 1.1.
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
}
