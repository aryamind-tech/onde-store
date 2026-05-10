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

import io.onde.store.anchor.StoreTimeAnchoringConfig;
import io.onde.store.crypto.TlsConfig;
import io.onde.store.producer.ProducerContext;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.List;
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
 * @param segmentRotationUtcHour UTC hour-of-day at which time-based segment rotation fires (range
 *     0..23, default 0). YAML key {@code segment.rotation_utc_hour}. Per D43.1 / D43.2.
 * @param segmentMaxBytes maximum segment size in bytes; rotation fires when current segment exceeds
 *     this (default 134217728 = 128 MiB). Must be {@code > 1048576} (1 MiB) — values below that
 *     almost certainly indicate a config typo. Per D43.1 / D43.2. YAML key {@code
 *     segment.max_bytes}.
 */
public record OndeNodeServerConfig(
        int port,
        Path dataDir,
        String nodeId,
        String producerId,
        int shardId,
        long segmentSize,
        KeyPair keyPair,
        boolean tlsEnabled,
        int segmentRotationUtcHour,
        long segmentMaxBytes,
        TlsConfig tlsConfig,
        StoreTimeAnchoringConfig timeAnchoring) {

    public static final int DEFAULT_SEGMENT_ROTATION_UTC_HOUR = 0;
    public static final long DEFAULT_SEGMENT_MAX_BYTES = 134_217_728L; // 128 MiB
    public static final long MIN_SEGMENT_MAX_BYTES = 1_048_576L; // 1 MiB

    /** Cluster id used when {@link #tlsEnabled} is true but {@link #tlsConfig} is left null. */
    public static final String DEFAULT_CLUSTER_ID = "default-cluster";

    /**
     * Default cadence for the bundled-defaults time-anchor scheduler — D50.7 / 09.07.1.2 ships 24
     * hours. Operators dial down to {@link StoreTimeAnchoringConfig#DEFAULT_CADENCE} (1 hour) or up
     * via the {@code time_anchoring.cadence} YAML key.
     */
    public static final Duration DEFAULT_BUNDLED_ANCHOR_CADENCE = Duration.ofHours(24);

    /** FreeTSA primary endpoint shipped in the bundled defaults (D50.2 / D50.7). */
    public static final StoreTimeAnchoringConfig.TsaEndpoint BUNDLED_FREETSA =
            new StoreTimeAnchoringConfig.TsaEndpoint("https://freetsa.org/tsr", "FreeTSA");

    /** DigiCert fallback endpoint shipped in the bundled defaults (D50.2 / D50.7). */
    public static final StoreTimeAnchoringConfig.TsaEndpoint BUNDLED_DIGICERT =
            new StoreTimeAnchoringConfig.TsaEndpoint(
                    "http://timestamp.digicert.com", "DigiCert SHA-256 RSA4096 TSA");

    /**
     * Bundled-defaults time-anchoring config. v0.1.0 ships time anchoring enabled by default with
     * FreeTSA primary + DigiCert fallback at 24h cadence (D50.7). Operators who want a different
     * TSA list, faster cadence, or anchoring fully off override this in {@link Builder}.
     */
    public static StoreTimeAnchoringConfig defaultBundledTimeAnchoring() {
        return new StoreTimeAnchoringConfig(
                /* enabled= */ true,
                List.of(BUNDLED_FREETSA, BUNDLED_DIGICERT),
                DEFAULT_BUNDLED_ANCHOR_CADENCE,
                /* redundancy= */ 1);
    }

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
        if (segmentRotationUtcHour < 0 || segmentRotationUtcHour > 23) {
            throw new IllegalArgumentException(
                    "segmentRotationUtcHour must be 0..23, got " + segmentRotationUtcHour);
        }
        if (segmentMaxBytes <= MIN_SEGMENT_MAX_BYTES) {
            throw new IllegalArgumentException(
                    "segmentMaxBytes must be > "
                            + MIN_SEGMENT_MAX_BYTES
                            + " (1 MiB) — values below this are almost certainly a typo; got "
                            + segmentMaxBytes);
        }
        if (timeAnchoring == null) {
            // Backward compat: callers that haven't been updated to wire timeAnchoring see the
            // disabled-default behaviour, NOT the bundled defaults. Bundled defaults are an opt-in
            // for callers using the Builder, which fills the field on their behalf.
            timeAnchoring = StoreTimeAnchoringConfig.disabled();
        }
        // tlsConfig nullable on purpose. When tlsEnabled=true and it's null, OndeNodeServer.start
        // synthesises a default TlsConfig with DEFAULT_CLUSTER_ID for backward compatibility with
        // callers that haven't yet wired explicit TlsConfig.
    }

    /** Resolved TlsConfig — the explicit one if provided, otherwise a sensible default. */
    public TlsConfig effectiveTlsConfig() {
        if (tlsConfig != null) {
            return tlsConfig;
        }
        return TlsConfig.builder(DEFAULT_CLUSTER_ID).build();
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
        private int segmentRotationUtcHour = DEFAULT_SEGMENT_ROTATION_UTC_HOUR;
        private long segmentMaxBytes = DEFAULT_SEGMENT_MAX_BYTES;
        private TlsConfig tlsConfig;
        // D50.7 / 09.07.1.2: bundled defaults — enabled by default, FreeTSA primary + DigiCert
        // fallback, 24h cadence. Operators who want anchoring off call .timeAnchoring(disabled())
        // explicitly; operators with their own TSA call .timeAnchoring(custom). The opinionated
        // default closes F-17.
        private StoreTimeAnchoringConfig timeAnchoring = defaultBundledTimeAnchoring();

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

        public Builder segmentRotationUtcHour(int hour) {
            this.segmentRotationUtcHour = hour;
            return this;
        }

        public Builder segmentMaxBytes(long bytes) {
            this.segmentMaxBytes = bytes;
            return this;
        }

        public Builder tlsConfig(TlsConfig tlsConfig) {
            this.tlsConfig = tlsConfig;
            return this;
        }

        /**
         * Override the default time-anchoring config. Pass {@link
         * StoreTimeAnchoringConfig#disabled()} to disable anchoring (chains revert to pre-D50
         * behaviour); pass a custom config to use customer-specified TSAs / cadence / redundancy.
         * If never called, the bundled defaults from {@link #defaultBundledTimeAnchoring()} ship
         * (FreeTSA + DigiCert at 24h cadence — D50.7 / 09.07.1.2).
         */
        public Builder timeAnchoring(StoreTimeAnchoringConfig timeAnchoring) {
            this.timeAnchoring = Objects.requireNonNull(timeAnchoring, "timeAnchoring");
            return this;
        }

        public OndeNodeServerConfig build() {
            return new OndeNodeServerConfig(
                    port,
                    dataDir,
                    nodeId,
                    producerId,
                    shardId,
                    segmentSize,
                    keyPair,
                    tlsEnabled,
                    segmentRotationUtcHour,
                    segmentMaxBytes,
                    tlsConfig,
                    timeAnchoring);
        }
    }
}
