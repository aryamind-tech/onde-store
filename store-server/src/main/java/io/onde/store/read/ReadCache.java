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
package io.onde.store.read;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Weigher;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import com.google.protobuf.ByteString;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.onde.store.cas.CasStore;
import io.onde.store.cas.proto.SegmentMetadata;
import io.onde.store.segment.SegmentDirectory;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

import io.onde.store.internal.read.CorruptSegmentException;
import io.onde.store.internal.read.PullHandler;
import io.onde.store.internal.read.SegmentReader;
/**
 * Per-node read cache for closed segments — T19 Read Cache. Caffeine LRU keyed by segment id, value
 * = the segment file's full bytes pulled into the heap. Total weight is bounded by the configured
 * byte budget (default 2 GiB) so a node holding the whole working set in memory never exceeds that
 * ceiling.
 *
 * <h2>Trustworthiness</h2>
 *
 * <p>On every cache miss the loader recomputes the segment's Merkle root via {@link
 * SegmentReader#merkleRoot(byte[])}. If the {@link SegmentMetadata} stored in {@link CasStore}
 * carries a non-empty {@code merkle_root}, the two are compared byte-for-byte and a mismatch raises
 * {@link CorruptSegmentException} — the prompt's "don't skip Merkle root verification" rule. Until
 * the Merkle builder lands (week 5, see {@code segment_metadata.proto}) the metadata field is empty
 * and verification is a no-op; the hook is wired so day-one verification just works once the field
 * is populated.
 *
 * <h2>Open vs closed</h2>
 *
 * <p>{@link #getClosedSegment(long)} refuses to load the currently-active segment — open segments
 * grow under the writer and would yield a stale cache entry the moment the next append commits.
 * Callers (the {@link PullHandler}) must read the active segment directly from {@link
 * io.onde.store.segment.OndeSegment#records()} on every pull.
 *
 * <h2>Metrics</h2>
 *
 * <p>{@link #registerMetrics(MeterRegistry, String)} binds {@code onde.read_cache.hit_rate} (and a
 * complementary {@code onde.read_cache.size_bytes} gauge) to the supplied registry. Caffeine's
 * {@link CacheStats} powers the values; the cache is built with {@code recordStats()}
 * unconditionally so the hit-rate signal is always meaningful.
 */
public final class ReadCache implements AutoCloseable {

    /** Default cache budget — T19 Read Cache spec defaults to 2 GiB per node. */
    public static final long DEFAULT_MAX_SIZE_BYTES = 2L * 1024 * 1024 * 1024;

    private final SegmentDirectory segments;
    private final CasStore cas;
    private final String producerId;
    private final int shardId;
    private final long maxSizeBytes;
    private final Cache<Long, byte[]> cache;

    private ReadCache(
            SegmentDirectory segments,
            CasStore cas,
            String producerId,
            int shardId,
            long maxSizeBytes,
            Cache<Long, byte[]> cache) {
        this.segments = segments;
        this.cas = cas;
        this.producerId = producerId;
        this.shardId = shardId;
        this.maxSizeBytes = maxSizeBytes;
        this.cache = cache;
    }

    /**
     * Build a {@code ReadCache} sized at {@code maxSizeBytes}. The cache is empty on construction;
     * entries are populated on first read of each closed segment.
     */
    public static ReadCache create(
            SegmentDirectory segments, CasStore cas, String producerId, int shardId) {
        return create(segments, cas, producerId, shardId, DEFAULT_MAX_SIZE_BYTES);
    }

    public static ReadCache create(
            SegmentDirectory segments,
            CasStore cas,
            String producerId,
            int shardId,
            long maxSizeBytes) {
        Objects.requireNonNull(segments, "segments");
        Objects.requireNonNull(cas, "cas");
        Objects.requireNonNull(producerId, "producerId");
        if (shardId < 0) {
            throw new IllegalArgumentException("shardId must be non-negative");
        }
        if (maxSizeBytes <= 0) {
            throw new IllegalArgumentException("maxSizeBytes must be positive");
        }
        // Weight = byte[] length so the cache enforces the byte budget directly.
        Weigher<Long, byte[]> weigher = (k, v) -> v.length;
        Cache<Long, byte[]> caffeine =
                Caffeine.newBuilder()
                        .maximumWeight(maxSizeBytes)
                        .weigher(weigher)
                        .recordStats()
                        .build();
        return new ReadCache(segments, cas, producerId, shardId, maxSizeBytes, caffeine);
    }

    /**
     * Bind hit-rate and size gauges to {@code registry}. Idempotent in the sense of "calling it
     * twice on the same cache produces two duplicate gauges with identical values" — the caller is
     * expected to call this once per cache lifecycle.
     */
    public void registerMetrics(MeterRegistry registry, String nodeId) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(nodeId, "nodeId");
        Tags tags = Tags.of("node_id", nodeId, "producer_id", producerId);
        Gauge.builder("onde.read_cache.hit_rate", this, ReadCache::hitRate)
                .description(
                        "Cache hit rate for closed-segment reads. 1.0 = every pull served from"
                                + " memory; 0.0 = every pull went to disk.")
                .tags(tags)
                .register(registry);
        Gauge.builder("onde.read_cache.size_bytes", this, c -> (double) c.weightedSizeBytes())
                .description(
                        "Bytes currently held in the read cache. Bounded by the configured"
                                + " budget (default 2 GiB).")
                .tags(tags)
                .register(registry);
    }

    /**
     * Load and return the bytes of the closed segment with id {@code segmentId}.
     *
     * @throws IllegalArgumentException if {@code segmentId} is the currently-active (open) segment
     *     — open segments mutate under the writer and must not be cached
     * @throws CorruptSegmentException if the loaded bytes' Merkle root disagrees with the metadata
     */
    public byte[] getClosedSegment(long segmentId) {
        if (segmentId == segments.activeSegmentId()) {
            throw new IllegalArgumentException(
                    "segment "
                            + segmentId
                            + " is the active (open) segment — must be read directly, not"
                            + " cached");
        }
        byte[] cached = cache.get(segmentId, this::loadAndVerify);
        // Caffeine treats a null returned from the loader as "do not cache" — in our case the
        // loader always returns non-null on success or throws, so cached is always non-null.
        return cached;
    }

    private byte[] loadAndVerify(long segmentId) {
        Path file = segments.segmentFile(segmentId);
        byte[] bytes;
        try {
            bytes = Files.readAllBytes(file);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to read segment file " + file, e);
        }
        Optional<SegmentMetadata> md = cas.getSegmentMetadata(producerId, shardId, segmentId);
        // Compute the segment's actual Merkle root once. We always pay the verification cost on
        // miss — the prompt's anti-pattern explicitly forbids skipping it.
        byte[] computed = SegmentReader.merkleRoot(bytes);
        ByteString expected = md.map(SegmentMetadata::getMerkleRoot).orElse(ByteString.EMPTY);
        if (!expected.isEmpty()) {
            byte[] expectedBytes = expected.toByteArray();
            if (!Arrays.equals(expectedBytes, computed)) {
                throw new CorruptSegmentException(
                        producerId, shardId, segmentId, expectedBytes, computed);
            }
        }
        // When metadata.merkle_root is empty the Merkle builder hasn't run for this segment
        // yet (week-5 deliverable). Computing the hash is still useful: it forces a full pass
        // over the bytes that catches mid-segment corruption (CRC mismatches) eagerly.
        return bytes;
    }

    /** Caffeine's running hit-rate. {@code 1.0} = every read served from memory. */
    public double hitRate() {
        CacheStats s = cache.stats();
        long total = s.hitCount() + s.missCount();
        return total == 0 ? 0.0 : (double) s.hitCount() / total;
    }

    public long hitCount() {
        return cache.stats().hitCount();
    }

    public long missCount() {
        return cache.stats().missCount();
    }

    public long evictionCount() {
        return cache.stats().evictionCount();
    }

    /** Bytes currently resident in the cache. */
    public long weightedSizeBytes() {
        return cache.policy()
                .eviction()
                .map(eviction -> eviction.weightedSize().orElse(0L))
                .orElse(0L);
    }

    public long maxSizeBytes() {
        return maxSizeBytes;
    }

    /** Drop everything. Useful in tests; otherwise rely on the configured eviction policy. */
    public void invalidateAll() {
        cache.invalidateAll();
    }

    @Override
    public void close() {
        cache.invalidateAll();
        cache.cleanUp();
    }
}
