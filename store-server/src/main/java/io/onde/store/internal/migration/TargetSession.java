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
package io.onde.store.internal.migration;

import java.nio.file.Path;
import java.util.Objects;

/**
 * Target-side state for one in-flight inbound migration (T15, prompt 04.05). The {@code Transfer}
 * gRPC handler creates one of these on receipt of the first {@code TransferHeader} message, writes
 * each {@code SegmentChunk} into {@link #stagingDir()}, and on {@code TransferEnd} runs the chain
 * verifier + etcd CAS. The session lives only for the duration of the bidi stream; on success the
 * staged files are atomically moved into the producer's live data dir, on failure they're deleted.
 */
public final class TargetSession {

    private final String producerId;
    private final int shardId;
    private final String sourceNodeId;
    private final long sourceGeneration;
    private final byte[] expectedHead;
    private final Path stagingDir;

    public TargetSession(
            String producerId,
            int shardId,
            String sourceNodeId,
            long sourceGeneration,
            byte[] expectedHead,
            Path stagingDir) {
        this.producerId = Objects.requireNonNull(producerId, "producerId");
        this.shardId = shardId;
        this.sourceNodeId = Objects.requireNonNull(sourceNodeId, "sourceNodeId");
        this.sourceGeneration = sourceGeneration;
        this.expectedHead = Objects.requireNonNull(expectedHead, "expectedHead").clone();
        this.stagingDir = Objects.requireNonNull(stagingDir, "stagingDir");
    }

    public String producerId() {
        return producerId;
    }

    public int shardId() {
        return shardId;
    }

    public String sourceNodeId() {
        return sourceNodeId;
    }

    public long sourceGeneration() {
        return sourceGeneration;
    }

    public byte[] expectedHead() {
        return expectedHead.clone();
    }

    public Path stagingDir() {
        return stagingDir;
    }
}
