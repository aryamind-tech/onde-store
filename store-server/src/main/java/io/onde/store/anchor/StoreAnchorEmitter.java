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
package io.onde.store.anchor;

/**
 * SPI for emitting an {@code ExternalTimeAnchor} event onto a producer's chain via the existing
 * Store producer write path (D50.1, prompt 09.14). The store wires this to {@code
 * ProducerContext.appendLifecycleEvent(...)} (or equivalent) so anchors are signed, hash-chained,
 * and segment-rotation-aware exactly like every other lifecycle leaf.
 */
@FunctionalInterface
public interface StoreAnchorEmitter {

    /**
     * Emit one anchor for the supplied producer and chain head.
     *
     * @param producerId logical producer id whose chain receives the anchor
     * @param chainHead 32-byte SHA-256 chain head bytes
     * @param token DER-encoded RFC 3161 TimeStampToken bytes returned by the TSA
     * @param tsaIdentity human-readable TSA identifier
     * @param hlc HLC at the moment of anchor emission
     */
    void emitAnchor(
            String producerId, byte[] chainHead, byte[] token, String tsaIdentity, long hlc);
}
