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
package io.onde.store.internal.segment;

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
