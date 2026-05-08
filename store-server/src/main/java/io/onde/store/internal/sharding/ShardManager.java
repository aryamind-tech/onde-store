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

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.producer.WriteResult;
import io.onde.store.producer.ProducerContext;
import io.onde.store.segment.CorruptionListener;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Per-producer manager that auto-splits a hot producer across N internal shards (T5 §10.1, prompt
 * 04.04).
 *
 * <h2>Architecture</h2>
 *
 * <p>One {@code ShardManager} owns N {@link ProducerContext} instances — one per shard. Each shard
 * has its own segment dir, its own RocksDB CAS, and its own hash chain; they are completely
 * independent on disk, just rooted under {@code dataDir/shard-N/}. The shard's CAS keys events by
 * {@code "producerId/N"}, so a single CAS row never serves two shards (T5 §10.1).
 *
 * <h2>Routing</h2>
 *
 * <p>{@link #write(byte[], byte[])} calls {@link ShardRouter#route} on the event key to pick a
 * shard and delegates to that shard's {@code ProducerContext.writeEvent}. The routing function is
 * deterministic for a given {@code (eventKey, numShards)} pair; per-key ordering is preserved
 * <em>within a stable shard count</em> and is best-effort across resharding events. Cross-shard
 * ordering is causal-only (via {@code intended_after}) — never total — and this is documented
 * explicitly on every public method that returns multi-shard data.
 *
 * <h2>Auto-scaling</h2>
 *
 * <p>An {@link EwmaRateMonitor} tracks the producer-wide write rate. When the EWMA exceeds {@link
 * ShardManagerConfig#scaleThresholdPerSec} <em>and</em> the cooldown since the previous scale event
 * has expired, the manager doubles the shard count (capped at {@link
 * ShardManagerConfig#maxShards}). Doubling — rather than +1 per event — matches T5 §10.1 ("N
 * doubles each time threshold is exceeded") and converges quickly under sustained load. Shard
 * creation goes through a {@link ShardCoordinator} CAS so peers serving the same producerId agree
 * on the new count (one-time etcd operation per new shard, per the prompt).
 *
 * <h2>Consumer API</h2>
 *
 * <p>{@link #events()} returns a merged iterator over every shard, in shard-major order: shard 0
 * first, then shard 1, and so on. Cross-shard ordering is undefined; consumers that require total
 * order must consume {@link #events(int)} for a specific shard.
 *
 * <h2>Threading</h2>
 *
 * <p>{@link #write(byte[], byte[])} is safe to call from multiple threads — but the underlying
 * {@code ProducerContext} is single-writer per shard. With consistent-hash routing each shard sees
 * writes from all callers concurrently; a per-shard lock serialises them so the segment append
 * contract is honoured. Each shard has its own lock so two shards write in parallel.
 */
public final class ShardManager implements AutoCloseable {

    private final ShardManagerConfig config;
    private final EwmaRateMonitor rateMonitor;
    private final LongSupplier nanoClock;

    /**
     * Per-shard producer contexts and per-shard write locks. Indexed by shard id 0..numShards-1.
     * Both lists grow under {@link #scaleLock} during a scale event; reads outside that lock take
     * snapshots so a concurrent grow doesn't tear the indexed access.
     */
    private volatile List<ProducerContext> shards;

    private volatile List<Object> writeLocks;

    private final Object scaleLock = new Object();
    private final AtomicLong lastScaleAtNanos = new AtomicLong();

    private final AtomicLong totalShardsCreated = new AtomicLong();

    private ShardManager(
            ShardManagerConfig config,
            List<ProducerContext> shards,
            List<Object> writeLocks,
            EwmaRateMonitor rateMonitor,
            LongSupplier nanoClock) {
        this.config = config;
        this.shards = shards;
        this.writeLocks = writeLocks;
        this.rateMonitor = rateMonitor;
        this.nanoClock = nanoClock;
        this.totalShardsCreated.set(shards.size());
        // Initialize "last scale" far enough in the past that the very first scale event isn't
        // blocked by cooldown. Cooldown only applies between successive scales.
        this.lastScaleAtNanos.set(nanoClock.getAsLong() - Duration.ofDays(365).toNanos());
    }

    /** Open a shard manager with the prompt's defaults from {@link ShardManagerConfig#defaults}. */
    public static ShardManager open(ShardManagerConfig config) throws IOException {
        return open(config, System::nanoTime);
    }

    /**
     * Test seam — open with an injectable nanosecond clock used by both the EWMA monitor and the
     * cooldown gate. Production code should call the single-arg overload.
     */
    public static ShardManager open(ShardManagerConfig config, LongSupplier nanoClock)
            throws IOException {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(nanoClock, "nanoClock");

        // Start with whatever the coordinator currently knows about — peers may already have
        // advanced the count beyond config.initialShardCount(). Take the max so a late-joining
        // node doesn't bring the cluster back down to 1 shard.
        int published = config.coordinator().currentShardCount(config.producerId());
        int startCount = Math.max(published, config.initialShardCount());
        startCount = Math.min(startCount, config.maxShards());

        List<ProducerContext> openedShards = new ArrayList<>(startCount);
        List<Object> openedLocks = new ArrayList<>(startCount);
        try {
            for (int i = 0; i < startCount; i++) {
                openedShards.add(openShard(config, i));
                openedLocks.add(new Object());
            }
        } catch (IOException | RuntimeException e) {
            // Roll back any opened shards before propagating.
            for (ProducerContext ctx : openedShards) {
                try {
                    ctx.close();
                } catch (Exception ignored) {
                    // best-effort cleanup
                }
            }
            throw e;
        }

        EwmaRateMonitor rateMonitor = new EwmaRateMonitor(config.ewmaWindow(), nanoClock);
        return new ShardManager(config, openedShards, openedLocks, rateMonitor, nanoClock);
    }

    /**
     * Append a new event to the shard chosen by {@link ShardRouter#route} from {@code eventKey}.
     * Records a tick on the rate monitor and may trigger an auto-scale if the EWMA crossed the
     * configured threshold.
     */
    public WriteResult write(byte[] eventKey, byte[] payload) throws IOException {
        return write(eventKey, payload, null);
    }

    /**
     * Idempotent overload — same dedup contract as {@link ProducerContext#writeEvent(byte[],
     * byte[])}.
     */
    public WriteResult write(byte[] eventKey, byte[] payload, byte[] idempotencyToken)
            throws IOException {
        Objects.requireNonNull(eventKey, "eventKey");
        Objects.requireNonNull(payload, "payload");
        rateMonitor.recordWrite();
        WriteResult result = doWrite(eventKey, payload, idempotencyToken);
        maybeScaleUp();
        return result;
    }

    private WriteResult doWrite(byte[] eventKey, byte[] payload, byte[] idempotencyToken)
            throws IOException {
        // Snapshot current shard list — the manager may grow during this call.
        List<ProducerContext> snapshot = shards;
        List<Object> locks = writeLocks;
        int shardIndex = ShardRouter.route(eventKey, snapshot.size());
        Object lock = locks.get(shardIndex);
        ProducerContext shard = snapshot.get(shardIndex);
        synchronized (lock) {
            return shard.writeEvent(payload, idempotencyToken);
        }
    }

    /**
     * Force a scale-up regardless of EWMA — exposed for tests that want to verify the routing /
     * coordinator paths without hammering the rate monitor.
     */
    public boolean forceScaleUp() throws IOException {
        synchronized (scaleLock) {
            return scaleUpUnderLock();
        }
    }

    private void maybeScaleUp() throws IOException {
        if (shards.size() >= config.maxShards()) {
            return;
        }
        if (rateMonitor.currentRatePerSec() < config.scaleThresholdPerSec()) {
            return;
        }
        long sinceScaleNanos = nanoClock.getAsLong() - lastScaleAtNanos.get();
        if (sinceScaleNanos < config.scaleCooldown().toNanos()) {
            return;
        }
        synchronized (scaleLock) {
            // Re-check everything under the lock — another writer may have just scaled.
            if (shards.size() >= config.maxShards()) {
                return;
            }
            if (rateMonitor.currentRatePerSec() < config.scaleThresholdPerSec()) {
                return;
            }
            sinceScaleNanos = nanoClock.getAsLong() - lastScaleAtNanos.get();
            if (sinceScaleNanos < config.scaleCooldown().toNanos()) {
                return;
            }
            scaleUpUnderLock();
        }
    }

    /**
     * Grow the shard count, doubling (capped at {@link ShardManagerConfig#maxShards}). Returns
     * {@code true} if at least one new shard was created. Caller must hold {@link #scaleLock}.
     */
    private boolean scaleUpUnderLock() throws IOException {
        int currentCount = shards.size();
        if (currentCount >= config.maxShards()) {
            return false;
        }
        int proposed = Math.min(currentCount * 2, config.maxShards());
        if (proposed <= currentCount) {
            return false;
        }
        if (!config.coordinator()
                .tryAdvanceShardCount(config.producerId(), currentCount, proposed)) {
            // A peer beat us to it. Pick up wherever the coordinator now sits and open the
            // missing shards locally — same code path as the watch-driven catch-up below.
            int peerCount = config.coordinator().currentShardCount(config.producerId());
            return openMissingShardsTo(peerCount) > 0;
        }
        int opened = openMissingShardsTo(proposed);
        lastScaleAtNanos.set(nanoClock.getAsLong());
        return opened > 0;
    }

    /**
     * Open additional shards locally until the manager owns {@code targetCount} shards. Returns the
     * number of shards actually opened. Caller must hold {@link #scaleLock}.
     */
    private int openMissingShardsTo(int targetCount) throws IOException {
        int opened = 0;
        if (targetCount <= shards.size()) {
            return 0;
        }
        // Build a fresh list rather than mutating in place — readers outside scaleLock take a
        // snapshot of the volatile reference and must see a consistent (size, indexed access)
        // pair without any tearing.
        List<ProducerContext> nextShards = new ArrayList<>(shards);
        List<Object> nextLocks = new ArrayList<>(writeLocks);
        for (int i = nextShards.size(); i < targetCount; i++) {
            nextShards.add(openShard(config, i));
            nextLocks.add(new Object());
            opened++;
        }
        shards = nextShards;
        writeLocks = nextLocks;
        totalShardsCreated.addAndGet(opened);
        return opened;
    }

    private static ProducerContext openShard(ShardManagerConfig config, int shardId)
            throws IOException {
        Path shardDir = config.dataDir().resolve("shard-" + shardId);
        return ProducerContext.open(
                shardDir,
                config.producerId(),
                shardId,
                config.segmentSize(),
                config.keyPair(),
                config.fsyncMode(),
                config.batchSize(),
                CorruptionListener.NONE);
    }

    /** Current shard count. Eventually consistent with the coordinator's view. */
    public int currentShardCount() {
        return shards.size();
    }

    /** Compute the routing decision for an event key under the current shard count. */
    public int routeShard(byte[] eventKey) {
        return ShardRouter.route(eventKey, shards.size());
    }

    /**
     * Snapshot of the EWMA write rate (events/sec). Reflects the producer-wide rate, not per shard.
     */
    public double currentRatePerSec() {
        return rateMonitor.currentRatePerSec();
    }

    /** Underlying producer context for a specific shard — exposed for tests and consumer wiring. */
    public ProducerContext shard(int shardId) {
        return shards.get(shardId);
    }

    /**
     * Iterate every event currently visible across all shards. Order: shard-major (shard 0 first,
     * then shard 1, …). <strong>Cross-shard ordering is undefined</strong> — total order is
     * preserved per shard only (T5 §10.1). Consumers that require strict per-key ordering must
     * either select a single {@link #events(int) shard} or use causal predecessors ({@code
     * intended_after}).
     */
    public Iterator<OndeEvent> events() {
        List<ProducerContext> snapshot = shards;
        List<Iterator<OndeEvent>> iters = new ArrayList<>(snapshot.size());
        for (ProducerContext ctx : snapshot) {
            iters.add(ctx.events());
        }
        return new ConcatIterator(iters);
    }

    /** Iterate every event for a specific shard. Total order — same contract as a single chain. */
    public Iterator<OndeEvent> events(int shardId) {
        return shards.get(shardId).events();
    }

    /**
     * Bind the {@code onde.producer.shards_count{producer=X}} gauge on {@code registry}, per the
     * prompt's metric requirement.
     */
    public void registerMetrics(MeterRegistry registry) {
        Objects.requireNonNull(registry, "registry");
        Tags tags = Tags.of("producer", config.producerId());
        Gauge.builder("onde.producer.shards_count", this, ShardManager::currentShardCount)
                .description(
                        "Current internal shard count for the producer (T5 §10.1). Grows when"
                                + " the EWMA write rate crosses the auto-split threshold.")
                .tags(tags)
                .register(registry);
    }

    /** Total number of shards ever opened by this manager — non-decreasing. */
    public long totalShardsCreated() {
        return totalShardsCreated.get();
    }

    /** Time since the most recent scale event, useful for tests asserting cooldown behaviour. */
    public Duration timeSinceLastScale() {
        return Duration.ofNanos(nanoClock.getAsLong() - lastScaleAtNanos.get());
    }

    @Override
    public void close() throws IOException {
        IOException firstFailure = null;
        for (ProducerContext ctx : shards) {
            try {
                ctx.close();
            } catch (IOException e) {
                if (firstFailure == null) {
                    firstFailure = e;
                }
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    /**
     * Sequentially concatenates a list of {@link OndeEvent} iterators in shard-major order. Not a
     * merge-sort; consumers needing chronological order across shards must do that themselves.
     */
    private static final class ConcatIterator implements Iterator<OndeEvent> {

        private final List<Iterator<OndeEvent>> iterators;
        private int cursor = 0;

        ConcatIterator(List<Iterator<OndeEvent>> iterators) {
            this.iterators = iterators;
        }

        @Override
        public boolean hasNext() {
            while (cursor < iterators.size() && !iterators.get(cursor).hasNext()) {
                cursor++;
            }
            return cursor < iterators.size();
        }

        @Override
        public OndeEvent next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return iterators.get(cursor).next();
        }
    }
}
