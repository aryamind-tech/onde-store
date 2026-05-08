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
package io.onde.store.internal.sharding;

import io.onde.protocol.producer.FsyncMode;
import io.onde.store.producer.ProducerContext;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.Objects;

/**
 * Configuration for {@link ShardManager} (T5 §10.1, prompt 04.04).
 *
 * <p>Defaults follow the prompt: 1 shard initially, 16 shards maximum, 500 writes/sec scale-up
 * threshold, 10-second EWMA window, 10-second cooldown after each scale event (hysteresis to
 * prevent oscillation under bursty load).
 */
public record ShardManagerConfig(
        Path dataDir,
        String producerId,
        KeyPair keyPair,
        long segmentSize,
        FsyncMode fsyncMode,
        int batchSize,
        int initialShardCount,
        int maxShards,
        int scaleThresholdPerSec,
        Duration ewmaWindow,
        Duration scaleCooldown,
        ShardCoordinator coordinator) {

    /** Default scale-up threshold — 500 writes/sec, per the prompt. */
    public static final int DEFAULT_SCALE_THRESHOLD_PER_SEC = 500;

    /** Default maximum shard count, per the prompt. */
    public static final int DEFAULT_MAX_SHARDS = 16;

    /** Default minimum cooldown between scale events — prevents eager creation under burst. */
    public static final Duration DEFAULT_SCALE_COOLDOWN = Duration.ofSeconds(10);

    public ShardManagerConfig {
        Objects.requireNonNull(dataDir, "dataDir");
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(keyPair, "keyPair");
        Objects.requireNonNull(fsyncMode, "fsyncMode");
        Objects.requireNonNull(ewmaWindow, "ewmaWindow");
        Objects.requireNonNull(scaleCooldown, "scaleCooldown");
        Objects.requireNonNull(coordinator, "coordinator");
        if (producerId.isEmpty()) {
            throw new IllegalArgumentException("producerId must not be empty");
        }
        if (segmentSize <= 0) {
            throw new IllegalArgumentException("segmentSize must be positive, got " + segmentSize);
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive, got " + batchSize);
        }
        if (initialShardCount < 1) {
            throw new IllegalArgumentException(
                    "initialShardCount must be >= 1, got " + initialShardCount);
        }
        if (maxShards < initialShardCount) {
            throw new IllegalArgumentException(
                    "maxShards ("
                            + maxShards
                            + ") must be >= initialShardCount ("
                            + initialShardCount
                            + ")");
        }
        if (scaleThresholdPerSec <= 0) {
            throw new IllegalArgumentException(
                    "scaleThresholdPerSec must be positive, got " + scaleThresholdPerSec);
        }
        if (ewmaWindow.isZero() || ewmaWindow.isNegative()) {
            throw new IllegalArgumentException("ewmaWindow must be positive, got " + ewmaWindow);
        }
        if (scaleCooldown.isNegative()) {
            throw new IllegalArgumentException(
                    "scaleCooldown must be non-negative, got " + scaleCooldown);
        }
    }

    /**
     * Build a config with the prompt's defaults — single shard initially, 500 writes/sec threshold,
     * 16 shards maximum, 10-second window and cooldown.
     */
    public static ShardManagerConfig defaults(
            Path dataDir, String producerId, KeyPair keyPair, ShardCoordinator coordinator) {
        return new ShardManagerConfig(
                dataDir,
                producerId,
                keyPair,
                ProducerContext.DEFAULT_SEGMENT_SIZE,
                ProducerContext.DEFAULT_FSYNC_MODE,
                ProducerContext.DEFAULT_BATCH_SIZE,
                /* initialShardCount */ 1,
                DEFAULT_MAX_SHARDS,
                DEFAULT_SCALE_THRESHOLD_PER_SEC,
                EwmaRateMonitor.DEFAULT_WINDOW,
                DEFAULT_SCALE_COOLDOWN,
                coordinator);
    }
}
