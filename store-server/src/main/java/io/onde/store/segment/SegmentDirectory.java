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

import java.nio.file.Path;
import java.util.List;

/**
 * Read-only view over the on-disk segment files for a single producer/shard.
 *
 * <p>Public-API surface returned from {@link
 * io.onde.store.producer.ProducerContext#segments()}. Hides the mutable
 * {@code SegmentManager} implementation (which lives under
 * {@code io.onde.store.internal.segment}) from external callers — embedders
 * see only the queries they need to read closed segments back, never the
 * segment-rotation / fsync / truncation machinery.
 *
 * <p>Resolution per PO.03 (D6 public-vs-internal classification): refactored
 * out of {@code SegmentManager} so the previously-public {@code segments()}
 * getter no longer leaks an implementation type.
 */
public interface SegmentDirectory {

    /**
     * Identifier of the segment that is currently being written to.
     *
     * <p>Monotonic across the producer's lifetime; rolls forward when the active segment fills.
     */
    long activeSegmentId();

    /**
     * Identifiers of every segment that has been sealed (rotated out of the active slot).
     *
     * <p>Returned in the order they were sealed (oldest first). Newly-rotated segments appear at
     * the tail.
     */
    List<Long> closedSegmentIds();

    /**
     * Filesystem path to the segment file for a given identifier.
     *
     * @param segmentId one of {@link #activeSegmentId()} or an entry in {@link #closedSegmentIds()}
     */
    Path segmentFile(long segmentId);

    /** Convenience: number of segments that have been sealed. */
    default int closedSegmentCount() {
        return closedSegmentIds().size();
    }
}
