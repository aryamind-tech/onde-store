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
package io.onde.store.internal.coordination;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.onde.proto.coordination.PrimaryRecord;
import io.onde.store.coordination.CoordinationStore;
import io.onde.store.internal.ConfigValidation;
import io.onde.store.internal.detection.PhiAccrualDetector;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Backup-side primary-promotion driver (T6 §11.1 Fenced Handover Protocol). Watches a {@link
 * PhiAccrualDetector} fed by heartbeats from the current primary; once phi crosses threshold the
 * promoter races to atomically claim primary ownership in etcd via {@link
 * EtcdCoordinator#tryBecomePrimary}. A successful CAS triggers the promotion callback which the
 * {@code BackupNodeServer} uses to flip its role from "follower" to "primary".
 *
 * <h2>Lifecycle</h2>
 *
 * <ol>
 *   <li>{@link #start()} — schedules a periodic poll every {@code pollInterval} (default 100ms)
 *   <li>Promotion is attempted at most once: after success the poller cancels itself and never
 *       fires again — the backup is now the primary, and a future demotion would be a fresh
 *       lifecycle event handled elsewhere
 *   <li>{@link #close()} — stops the poller, releases the internal scheduler
 * </ol>
 *
 * <h2>Failure modes</h2>
 *
 * <ul>
 *   <li><strong>etcd unreachable</strong>: poll continues firing — the backup retries until etcd is
 *       back. Without etcd we cannot safely promote (would risk split-brain).
 *   <li><strong>CAS lost to another claimant</strong>: another node beat us. We don't retry — a
 *       third node has already taken over. We log and stay as backup. (Future prompt may add
 *       re-discovery.)
 * </ul>
 *
 * <h2>Chain-promotion guard (prompt 02.10c)</h2>
 *
 * <p>{@link Builder#expectedPredecessor expectedPredecessor} pins this promoter to the primary it
 * was watching at construction time. Generation-only CAS is not enough to prevent two backups from
 * each "succeeding" promotion when their polls arrive sequentially: backup-A wins gen=2, backup-B's
 * later poll reads the new record (gen=2, primary=A) and CAS-es to gen=3 with itself, leaving the
 * cluster with backup-B promoted but no remaining backups (A had already deregistered itself). The
 * predecessor pin makes the second promoter refuse: if the etcd record no longer points at the
 * predecessor we were watching, somebody else already replaced it and we have no business taking
 * over. {@code null} predecessor preserves legacy behaviour for the bootstrap case (no primary
 * exists yet) — every other call site MUST pass the current primary's nodeId. Refusals increment
 * {@link #chainPromotionRefusedCount} so a coordination misbehaviour is observable.
 */
public final class BackupPromoter implements AutoCloseable {

    /** Default cadence at which phi is checked. */
    public static final Duration DEFAULT_POLL_INTERVAL = Duration.ofMillis(100);

    private final CoordinationStore coordinator;
    private final PhiAccrualDetector detector;
    private final String producerId;
    private final String thisNodeId;
    private final String expectedPredecessor;
    private final double phiThreshold;
    private final Duration pollInterval;
    private final PromotionCallback onPromoted;
    private final ScheduledExecutorService scheduler;
    private final boolean ownsScheduler;
    private final AtomicBoolean promoted = new AtomicBoolean(false);
    private final AtomicBoolean stopped = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * Number of poll ticks where an etcd RPC threw {@link EtcdUnavailableException}, forcing the
     * promoter to retry next tick (prompt 02.10, Gap C). Surfaced via {@code
     * onde.coordination.promoter.etcd_unavailable_retries} so a sustained etcd outage during a
     * suspected failover paints a visible spike.
     */
    private final AtomicLong etcdUnavailableRetries = new AtomicLong();

    /**
     * Times this promoter saw a primary record in etcd that no longer matched its {@link
     * #expectedPredecessor} and refused to promote (prompt 02.10c). A non-zero count means another
     * backup beat us to the failover and we correctly stood down — the cluster did not pick up a
     * second, would-be-empty primary.
     */
    private final AtomicLong chainPromotionRefused = new AtomicLong();

    private ScheduledFuture<?> task;

    public static Builder builder() {
        return new Builder();
    }

    private BackupPromoter(
            CoordinationStore coordinator,
            PhiAccrualDetector detector,
            String producerId,
            String thisNodeId,
            String expectedPredecessor,
            double phiThreshold,
            Duration pollInterval,
            PromotionCallback onPromoted,
            ScheduledExecutorService scheduler,
            boolean ownsScheduler) {
        this.coordinator = coordinator;
        this.detector = detector;
        this.producerId = producerId;
        this.thisNodeId = thisNodeId;
        this.expectedPredecessor = expectedPredecessor;
        this.phiThreshold = phiThreshold;
        this.pollInterval = pollInterval;
        this.onPromoted = onPromoted;
        this.scheduler = scheduler;
        this.ownsScheduler = ownsScheduler;
    }

    /** Start polling. Idempotent. */
    public void start() {
        if (closed.get()) {
            throw new IllegalStateException("BackupPromoter is closed");
        }
        if (task != null) {
            return;
        }
        task =
                scheduler.scheduleAtFixedRate(
                        this::tryPromote,
                        pollInterval.toMillis(),
                        pollInterval.toMillis(),
                        TimeUnit.MILLISECONDS);
    }

    /** True after a successful etcd CAS — this node is now the primary. */
    public boolean isPromoted() {
        return promoted.get();
    }

    /**
     * True after the promoter has stopped polling — either because it won, lost the CAS race, or
     * refused promotion under the predecessor guard. Once stopped the promoter never fires again.
     */
    public boolean isStopped() {
        return stopped.get();
    }

    /**
     * How many poll ticks raced into an {@link EtcdUnavailableException} and had to retry (prompt
     * 02.10, Gap C). Monotonically increasing.
     */
    public long etcdUnavailableRetryCount() {
        return etcdUnavailableRetries.get();
    }

    /**
     * How many poll ticks observed a primary record whose nodeId no longer matched our {@link
     * Builder#expectedPredecessor expectedPredecessor} and refused to promote (prompt 02.10c).
     * Monotonically increasing; non-zero indicates this promoter correctly declined a chain
     * promotion after another backup had already won the failover.
     */
    public long chainPromotionRefusedCount() {
        return chainPromotionRefused.get();
    }

    /**
     * Bind {@code onde.coordination.promoter.etcd_unavailable_retries} and {@code
     * onde.coordination.promoter.chain_promotion_refused} on {@code registry}. Tag {@code node_id}
     * identifies the suspected new primary. Operators see the etcd-retry gauge climb when the
     * backup is trying to claim the role but etcd is partitioned, and see the chain-refused gauge
     * climb when this backup correctly stood down because another peer had already promoted.
     */
    public void registerMetrics(MeterRegistry registry) {
        Objects.requireNonNull(registry, "registry");
        Tags tags = Tags.of("node_id", thisNodeId, "producer_id", producerId);
        Gauge.builder(
                        "onde.coordination.promoter.etcd_unavailable_retries",
                        this,
                        p -> (double) p.etcdUnavailableRetryCount())
                .description(
                        "Number of poll ticks where the BackupPromoter could not reach etcd to"
                                + " claim primary ownership. A sustained climb during a suspected"
                                + " failover indicates a coordination outage blocking promotion.")
                .tags(tags)
                .register(registry);
        Gauge.builder(
                        "onde.coordination.promoter.chain_promotion_refused",
                        this,
                        p -> (double) p.chainPromotionRefusedCount())
                .description(
                        "Number of poll ticks where the BackupPromoter saw a primary record that"
                                + " no longer matched its expectedPredecessor and refused to"
                                + " promote. Non-zero means another backup beat us to the"
                                + " failover; we correctly stood down to prevent a second"
                                + " would-be-empty primary.")
                .tags(tags)
                .register(registry);
    }

    private void tryPromote() {
        if (stopped.get() || closed.get()) {
            return;
        }
        if (!detector.isLikelyFailed(phiThreshold)) {
            return;
        }
        // Read the current generation, attempt to claim it+1. If etcd is down we'll come
        // back next tick.
        Optional<PrimaryRecord> current;
        try {
            current = coordinator.getCurrentPrimary(producerId);
        } catch (EtcdUnavailableException e) {
            etcdUnavailableRetries.incrementAndGet();
            return;
        }
        // Chain-promotion guard (prompt 02.10c). If a predecessor was specified and the etcd
        // record has already been replaced with a different node, somebody else won the
        // failover before us — promoting now would create a second, would-be-empty primary
        // (the prior winner has already deregistered itself from the backup list, so our
        // post-promotion listBackups would return zero peers). Stop polling permanently.
        // Empty current is fine (legitimate first-promotion or post-bootstrap window): the
        // existing CAS path will handle it, and the etcd Txn itself rejects conflicting
        // writes.
        if (expectedPredecessor != null
                && current.isPresent()
                && !current.get().getNodeId().equals(expectedPredecessor)) {
            chainPromotionRefused.incrementAndGet();
            stopped.set(true);
            cancelTask();
            return;
        }
        long expectedGen = current.map(PrimaryRecord::getGeneration).orElse(0L);
        long newGen = expectedGen + 1;
        boolean won;
        try {
            won = coordinator.tryBecomePrimary(producerId, expectedGen, newGen, thisNodeId);
        } catch (EtcdUnavailableException e) {
            etcdUnavailableRetries.incrementAndGet();
            return;
        }
        if (!won) {
            // Another node won the CAS race between our read and our write. Per the spec
            // anti-pattern "Don't fight over primary role — losing side always yields", we
            // stop polling. The peer that won is the rightful primary; if it later fails,
            // a fresh promoter (built by the operator) can try again.
            stopped.set(true);
            cancelTask();
            return;
        }
        promoted.set(true);
        stopped.set(true);
        cancelTask();
        if (onPromoted != null) {
            try {
                onPromoted.onPromoted(producerId, newGen);
            } catch (RuntimeException e) {
                // Caller's failure to handle the callback should not crash the scheduler.
            }
        }
    }

    private void cancelTask() {
        if (task != null) {
            task.cancel(false);
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        cancelTask();
        if (ownsScheduler) {
            scheduler.shutdownNow();
        }
    }

    /** Hook fired exactly once when this backup becomes primary in etcd. */
    @FunctionalInterface
    public interface PromotionCallback {
        void onPromoted(String producerId, long newGeneration);
    }

    /** Builder so the long parameter list doesn't poison the constructor. */
    public static final class Builder {
        private CoordinationStore coordinator;
        private PhiAccrualDetector detector;
        private String producerId;
        private String thisNodeId;
        private String expectedPredecessor;
        private boolean expectedPredecessorSet;
        private double phiThreshold = PhiAccrualDetector.DEFAULT_THRESHOLD;
        private Duration pollInterval = DEFAULT_POLL_INTERVAL;
        private PromotionCallback onPromoted;
        private ScheduledExecutorService scheduler;

        public Builder coordinator(CoordinationStore coordinator) {
            this.coordinator = coordinator;
            return this;
        }

        public Builder detector(PhiAccrualDetector detector) {
            this.detector = detector;
            return this;
        }

        public Builder producerId(String producerId) {
            this.producerId = producerId;
            return this;
        }

        public Builder thisNodeId(String thisNodeId) {
            this.thisNodeId = thisNodeId;
            return this;
        }

        /**
         * Pin the promoter to the primary nodeId it was watching at construction time (prompt
         * 02.10c). The promoter will refuse to promote if the etcd primary record no longer points
         * at this node — that means another backup already won the failover and a chain promotion
         * would leave us with a primary that has zero remaining backups. Pass {@code null} only for
         * the bootstrap case where no primary exists yet; every production call site MUST pass the
         * current primary's nodeId. This setter MUST be called before {@link #build()}; the lack of
         * a default is deliberate so call sites cannot silently inherit unsafe behaviour.
         */
        public Builder expectedPredecessor(String expectedPredecessor) {
            this.expectedPredecessor = expectedPredecessor;
            this.expectedPredecessorSet = true;
            return this;
        }

        public Builder phiThreshold(double threshold) {
            this.phiThreshold = ConfigValidation.requirePhiThresholdInRange(threshold);
            return this;
        }

        public Builder pollInterval(Duration interval) {
            this.pollInterval =
                    io.onde.store.internal.ConfigValidation.requirePositive(
                            interval, "pollInterval");
            return this;
        }

        public Builder onPromoted(PromotionCallback callback) {
            this.onPromoted = callback;
            return this;
        }

        public Builder scheduler(ScheduledExecutorService scheduler) {
            this.scheduler = scheduler;
            return this;
        }

        public BackupPromoter build() {
            Objects.requireNonNull(coordinator, "coordinator");
            Objects.requireNonNull(detector, "detector");
            Objects.requireNonNull(producerId, "producerId");
            Objects.requireNonNull(thisNodeId, "thisNodeId");
            if (!expectedPredecessorSet) {
                throw new IllegalStateException(
                        "expectedPredecessor must be set explicitly (pass null only for bootstrap"
                                + " — no current primary in etcd). See BackupPromoter javadoc"
                                + " (prompt 02.10c).");
            }
            ScheduledExecutorService sched = scheduler;
            boolean owns = false;
            if (sched == null) {
                sched =
                        Executors.newSingleThreadScheduledExecutor(
                                r -> {
                                    Thread t = new Thread(r, "onde-backup-promoter-" + thisNodeId);
                                    t.setDaemon(true);
                                    return t;
                                });
                owns = true;
            }
            return new BackupPromoter(
                    coordinator,
                    detector,
                    producerId,
                    thisNodeId,
                    expectedPredecessor,
                    phiThreshold,
                    pollInterval,
                    onPromoted,
                    sched,
                    owns);
        }
    }
}
