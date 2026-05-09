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
package io.onde.store.internal.index;

/**
 * Unrecoverable failure inside {@link RocksDbIndex}. Distinguished from {@code
 * io.onde.store.cas.CasStoreException} so callers can attribute index failures separately from
 * CAS-store failures (different recovery paths — CAS errors are typically fatal to the producer;
 * index errors trigger a D45.5 rebuild).
 */
public final class RocksDbIndexException extends RuntimeException {

    public RocksDbIndexException(String message) {
        super(message);
    }

    public RocksDbIndexException(String message, Throwable cause) {
        super(message, cause);
    }
}
