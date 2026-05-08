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

/**
 * Strategy for materializing a signed {@code SegmentRotation} lifecycle event at the moment a
 * {@link SegmentManager} rotates segments.
 *
 * <p>Per D43 / Q-LE resolutions:
 *
 * <ul>
 *   <li><b>Q-LE-1 (schema_hash)</b>: implementations use {@link
 *       io.onde.protocol.lifecycle.LifecycleSchemaHashes#SEGMENT_ROTATION} as the event's
 *       schema_hash so verifiers can identify the lifecycle type without parsing the payload.
 *   <li><b>Q-LE-2 (architecture)</b>: the emitter is invoked INLINE inside {@link
 *       SegmentManager#rotate(SegmentRotationManager.Trigger)} after the new segment is open but
 *       before any user-event lands on it. The emitted event is appended directly to the new {@link
 *       io.onde.store.segment.OndeSegment} and fed as leaf 0 to the new Merkle tree — NOT routed
 *       through {@link SegmentManager#append(byte[])}, which would re-evaluate rotation triggers
 *       (semantic loop). Suppression is therefore implicit by virtue of the direct-append path.
 *   <li><b>Q-LE-3 (placement)</b>: the lifecycle event is event 0 in the new segment with {@code
 *       parent_hash} = chain head from the prior segment's last event, preserving cross- segment
 *       chain continuity.
 * </ul>
 *
 * <p>Single-writer invariant applies — the emitter is called only from the writer thread that holds
 * the {@link SegmentManager}'s implicit append-path lock.
 */
public interface SegmentRotationEmitter {

    /**
     * Build, sign, and CAS-publish a SegmentRotation lifecycle event.
     *
     * <p>Implementations must update the producer's chain head ({@code cas_heads}) atomically to
     * the emitted event's hash so the very next regular event in the new segment chains off this
     * lifecycle event (rather than the prior segment's last event). Returns the encoded event bytes
     * plus its 32-byte hash so {@link SegmentManager} can append to disk and feed the new Merkle
     * tree.
     *
     * @return the emitted event's encoded bytes + hash, or {@code null} to skip emission for this
     *     rotation (e.g. when the emitter is disabled in test mode)
     */
    EmittedRotationEvent emit(RotationContext ctx);

    /**
     * Context describing the rotation being committed. All fields refer to the JUST-SEALED segment.
     */
    record RotationContext(
            long sealedSegmentId,
            byte[] sealedSegmentRoot,
            byte[] parentSegmentRoot,
            long sealedLeafCount,
            SegmentRotationManager.Trigger trigger) {}

    /**
     * Emission result. {@code encoded} is appended to the new segment; {@code eventHash} is leaf 0.
     */
    record EmittedRotationEvent(byte[] encoded, byte[] eventHash) {}

    /** No-op emitter — used by tests and back-compat callers that don't yet supply a producer. */
    SegmentRotationEmitter NO_OP = ctx -> null;
}
