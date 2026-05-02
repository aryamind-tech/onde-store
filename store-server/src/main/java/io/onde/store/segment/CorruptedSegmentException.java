/*
 * Copyright (c) 2026 The Onde Authors.
 * Licensed under the Business Source License 1.1.
 */
package io.onde.store.segment;

import java.io.IOException;

/**
 * Thrown when a segment file fails an integrity check: bad header magic or version, invalid record
 * length, or a CRC32 mismatch on a record payload.
 */
public final class CorruptedSegmentException extends IOException {

    private static final long serialVersionUID = 1L;

    public CorruptedSegmentException(String message) {
        super(message);
    }

    public CorruptedSegmentException(String message, Throwable cause) {
        super(message, cause);
    }
}
