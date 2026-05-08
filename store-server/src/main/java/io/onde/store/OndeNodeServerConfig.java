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
package io.onde.store;

import io.onde.store.producer.ProducerContext;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.Objects;

/**
 * Configuration for one {@link OndeNodeServer}. Single-producer scope for now — multi-producer
 * routing lands in a later prompt. Most fields have sensible defaults from {@link Builder} so tests
 * and the {@code OndeNodeMain} CLI stay terse.
 *
 * @param port TCP port to listen on; {@code 0} = auto-assign (test mode)
 * @param dataDir filesystem root for the producer's segments + CAS store
 * @param nodeId logical identity used in heartbeats and ack attribution
 * @param producerId producer name this server hosts (matches {@code ProducerContext.producerId})
 * @param shardId shard within {@code producerId}
 * @param segmentSize size in bytes of each {@link io.onde.store.segment.OndeSegment} file
 * @param keyPair ECDSA P-256 keypair — private signs events, public derives the producer-key
 *     fingerprint
 * @param tlsEnabled if {@code true}, mTLS is required; if {@code false}, plaintext (dev only)
 */
public record OndeNodeServerConfig(
        int port,
        Path dataDir,
        String nodeId,
        String producerId,
        int shardId,
        long segmentSize,
        KeyPair keyPair,
        boolean tlsEnabled) {

    public OndeNodeServerConfig {
        Objects.requireNonNull(dataDir, "dataDir");
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(keyPair, "keyPair");
        if (port < 0 || port > 65_535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
        if (shardId < 0) {
            throw new IllegalArgumentException("shardId must be non-negative: " + shardId);
        }
        if (segmentSize < 4096L) {
            throw new IllegalArgumentException("segmentSize too small: " + segmentSize);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Mutable builder so tests can override one field at a time. */
    public static final class Builder {
        private int port = 7000;
        private Path dataDir;
        private String nodeId = "node-0";
        private String producerId = "default";
        private int shardId = 0;
        private long segmentSize = ProducerContext.DEFAULT_SEGMENT_SIZE;
        private KeyPair keyPair;
        private boolean tlsEnabled;

        public Builder port(int port) {
            this.port = port;
            return this;
        }

        public Builder dataDir(Path dataDir) {
            this.dataDir = dataDir;
            return this;
        }

        public Builder nodeId(String nodeId) {
            this.nodeId = nodeId;
            return this;
        }

        public Builder producerId(String producerId) {
            this.producerId = producerId;
            return this;
        }

        public Builder shardId(int shardId) {
            this.shardId = shardId;
            return this;
        }

        public Builder segmentSize(long segmentSize) {
            this.segmentSize = segmentSize;
            return this;
        }

        public Builder keyPair(KeyPair keyPair) {
            this.keyPair = keyPair;
            return this;
        }

        public Builder tlsEnabled(boolean tlsEnabled) {
            this.tlsEnabled = tlsEnabled;
            return this;
        }

        public OndeNodeServerConfig build() {
            return new OndeNodeServerConfig(
                    port, dataDir, nodeId, producerId, shardId, segmentSize, keyPair, tlsEnabled);
        }
    }
}
