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
package io.onde.store.segment;

import java.io.IOException;

/**
 * Thrown by {@link OndeSegment#append(byte[])} when the requested record would not fit in the
 * remaining space of the segment. Recoverable: the caller is expected to roll over to a new segment
 * and retry.
 */
public final class SegmentFullException extends IOException {

    private static final long serialVersionUID = 1L;

    private final long currentSize;
    private final long maxSize;
    private final int requestedRecordBytes;

    public SegmentFullException(long currentSize, long maxSize, int requestedRecordBytes) {
        super(
                String.format(
                        "Segment full: cannot append %d-byte record"
                                + " (current=%d, max=%d, free=%d)",
                        requestedRecordBytes, currentSize, maxSize, maxSize - currentSize));
        this.currentSize = currentSize;
        this.maxSize = maxSize;
        this.requestedRecordBytes = requestedRecordBytes;
    }

    public long currentSize() {
        return currentSize;
    }

    public long maxSize() {
        return maxSize;
    }

    public int requestedRecordBytes() {
        return requestedRecordBytes;
    }
}
