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


import io.onde.store.internal.segment.SegmentManager;
/**
 * Hook invoked by {@link OndeSegment} (and {@link SegmentManager}) on detection of non-recoverable
 * on-disk corruption — failed CRC, truncated record past the published write position, header magic
 * mismatch on open, etc.
 *
 * <p>onde-core has no opinion on what should happen as a result; the production server
 * (onde-server) wires this to the node-level health state, which transitions to read-only on first
 * call. Tests can wire a no-op or a counter.
 *
 * <p>Implementations must be cheap and side-effect-free relative to the segment's mmap — they run
 * inside the read path and are expected to record state and return promptly.
 */
@FunctionalInterface
public interface CorruptionListener {

    /** No-op listener — used when callers don't care about corruption escalation. */
    CorruptionListener NONE = (detail, cause) -> {};

    /** Fired exactly once per detected corruption with a human-readable description. */
    void onCorruption(String detail, Throwable cause);
}
