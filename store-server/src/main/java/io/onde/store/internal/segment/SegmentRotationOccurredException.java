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
 * Signal that {@link SegmentManager#appendWithLeaf(byte[], byte[])} rotated the active segment
 * before (or during recovery from a {@code SegmentFullException}) the caller's event could be
 * appended. The rotation has already completed: the prior segment is sealed, a new active segment
 * is open, and a {@code SegmentRotation} lifecycle event has been emitted (when an emitter is
 * installed) — including a CAS update of the chain head to the lifecycle event's hash.
 *
 * <p>The caller's event was NOT appended. The caller must re-read the chain head and recompute its
 * preimage so the event chains off the lifecycle event rather than the now-stale prior head.
 *
 * <p>Only thrown from {@link SegmentManager#appendWithLeaf(byte[], byte[])} when {@code eventHash}
 * is non-null — i.e. when the caller is participating in chain-linkage and needs to know the head
 * has moved. The legacy {@link SegmentManager#append(byte[])} (eventHash null) keeps the original
 * semantics: rotate transparently and append the event in the new segment.
 */
public final class SegmentRotationOccurredException extends IOException {

    private final SegmentRotationManager.Trigger trigger;

    public SegmentRotationOccurredException(SegmentRotationManager.Trigger trigger) {
        super("segment rotation fired before append; chain head has advanced (" + trigger + ")");
        this.trigger = trigger;
    }

    public SegmentRotationManager.Trigger trigger() {
        return trigger;
    }
}
