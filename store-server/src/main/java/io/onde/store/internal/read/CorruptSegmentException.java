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
package io.onde.store.internal.read;

import io.onde.protocol.event.EventHash;
import io.onde.store.read.ReadCache;

/**
 * Thrown by {@link ReadCache} when the Merkle root computed from a freshly-loaded segment does not
 * match the value stored in {@link io.onde.store.cas.proto.SegmentMetadata}. This is a loud
 * failure: the segment file disagrees with what the chain has acknowledged, and the read path must
 * refuse to serve potentially-tampered data.
 */
public final class CorruptSegmentException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final String producerId;
    private final int shardId;
    private final long segmentId;
    private final byte[] expectedRoot;
    private final byte[] actualRoot;

    public CorruptSegmentException(
            String producerId,
            int shardId,
            long segmentId,
            byte[] expectedRoot,
            byte[] actualRoot) {
        super(
                "Merkle-root mismatch for segment "
                        + producerId
                        + "/"
                        + shardId
                        + "/"
                        + segmentId
                        + ": expected="
                        + new EventHash(expectedRoot).toHex()
                        + " actual="
                        + new EventHash(actualRoot).toHex());
        this.producerId = producerId;
        this.shardId = shardId;
        this.segmentId = segmentId;
        this.expectedRoot = expectedRoot.clone();
        this.actualRoot = actualRoot.clone();
    }

    public String producerId() {
        return producerId;
    }

    public int shardId() {
        return shardId;
    }

    public long segmentId() {
        return segmentId;
    }

    public byte[] expectedRoot() {
        return expectedRoot.clone();
    }

    public byte[] actualRoot() {
        return actualRoot.clone();
    }
}
