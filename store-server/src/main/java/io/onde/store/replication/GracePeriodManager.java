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
package io.onde.store.replication;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.onde.proto.AppendResponse;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.cas.CasStore;
import io.onde.store.cas.proto.DegradationMetadata;
import io.onde.store.internal.detection.PhiAccrualDetector;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Three-state observable-degradation manager (T6 §11.1, T5 §10.3, invariant I1).
 *
 * <pre>
 *                ┌────── replication healthy ──────┐
 *                │                                  │
 *      grace timer expires                  backup ack received +
 *      OR explicit shutdown                 pendingRecovery replayed
 *                │                                  │
 *                ▼                                  ▼
 *  ┌─────────────────┐   replication fails    ┌─────────────┐
 *  │  WRITE_BLOCKED  │ ◄───────────────────── │  DEGRADED   │
 *  │  (writes throw) │                        │ (writes ok, │
 *  └─────────────────┘                        │  flagged)   │
 *           ▲                                 └─────────────┘
 *           │ writes fail with                       ▲
 *           │ WriteUnavailableException              │ phi crosses
 *           │                                        │ threshold OR
 *           │                                        │ replication ack timeout
 *           │                                        │
 *           └──────────── HEALTHY ───────────────────┘
 * </pre>
 *
 * <h2>Per-event flow</h2>
 *
 * <ol>
 *   <li><strong>HEALTHY</strong>: caller sends event through {@link
 *       ReplicationStreamClient#replicateAndWaitAck}; on ack within {@code replicationTimeout}
 *       returns {@link AppendResponse.Durability#REGIONAL}; on failure transitions to DEGRADED.
 *   <li><strong>DEGRADED</strong>: event is added to a {@code pendingRecovery} deque, written to
 *       {@code cf_degradation} with a fresh {@code degradation_window_id}, and acked as {@link
 *       AppendResponse.Durability#DEGRADED}. A background reconnect attempt fires off and replays
 *       pending events in order if it succeeds.
 *   <li><strong>WRITE_BLOCKED</strong>: caller receives a {@link WriteUnavailableException}.
 * </ol>
 *
 * <h2>Recovery</h2>
 *
 * <p>When the reconnect succeeds — either the existing replication client recovers or a fresh one
 * is built via the supplied {@link Supplier} — every event in {@code pendingRecovery} is replayed
 * in FIFO order, each one's {@code restored_at} timestamp is written to {@code cf_degradation}, and
 * the manager transitions back to HEALTHY.
 */
public final class GracePeriodManager implements AutoCloseable {

    /** Default grace period — T5 §10.3 "Grace period default: 10 seconds. Configurable...". */
    public static final Duration DEFAULT_GRACE_PERIOD = Duration.ofSeconds(10);

    /** Default cadence at which the manager polls phi for slow-failure detection. */
    public static final Duration DEFAULT_PHI_POLL_INTERVAL = Duration.ofMillis(100);

    /** State machine — one of HEALTHY / DEGRADED / WRITE_BLOCKED. */
    public enum State {
        HEALTHY,
        DEGRADED,
        WRITE_BLOCKED
    }

    private final CasStore cas;
    private final PhiAccrualDetector detector;
    private final Supplier<ReplicationStreamClient> replicationFactory;
    private final Duration gracePeriod;
    private final Duration replicationTimeout;
    private final Duration phiPollInterval;
    private final double phiThreshold;
    private final Clock clock;
    private final ScheduledExecutorService scheduler;

    /**
     * Optional hook fired exactly once when the grace-period timer trips this manager into {@link
     * State#WRITE_BLOCKED}. Wired by the multi-backup cluster code (prompt 02.07b) so a
     * permanent-failure transition can attempt {@link
     * io.onde.store.internal.coordination.ActiveSetManager#removeBackupFromActiveSet} before the
     * cluster-wide ack semantics are forced into refusal.
     */
    private final Runnable onGracePeriodExpired;

    private final Object lock = new Object();
    private volatile State state = State.HEALTHY;
    private volatile String currentWindowId;
    private volatile long degradedAtMillis;
    private final Deque<OndeEvent> pendingRecovery = new ArrayDeque<>();
    private final AtomicReference<ReplicationStreamClient> replication = new AtomicReference<>();

    /**
     * Number of times the reconnect path closed an orphaned {@link ReplicationStreamClient} after
     * swapping in a fresh one (prompt 02.10c follow-up — resource-leak fix in {@link
     * #tryReconnect}). A persistent climb in production indicates frequent backup stalls forcing
     * reconnects; surfaces via {@code onde.replication.client.closed.count} when {@link
     * #registerMetrics} is wired by the caller.
     */
    private final AtomicLong reconnectClientClosed = new AtomicLong();

    private ScheduledFuture<?> gracePeriodTimer;
    private ScheduledFuture<?> reconnectTimer;
    private ScheduledFuture<?> phiPollerTask;
    private volatile boolean closed;

    public static Builder builder() {
        return new Builder();
    }

    private GracePeriodManager(
            CasStore cas,
            PhiAccrualDetector detector,
            Supplier<ReplicationStreamClient> replicationFactory,
            ReplicationStreamClient initialReplication,
            Duration gracePeriod,
            Duration replicationTimeout,
            Duration phiPollInterval,
            double phiThreshold,
            Clock clock,
            ScheduledExecutorService scheduler,
            Runnable onGracePeriodExpired) {
        this.cas = cas;
        this.detector = detector;
        this.replicationFactory = replicationFactory;
        this.replication.set(initialReplication);
        this.gracePeriod = gracePeriod;
        this.replicationTimeout = replicationTimeout;
        this.phiPollInterval = phiPollInterval;
        this.phiThreshold = phiThreshold;
        this.clock = clock;
        this.scheduler = scheduler;
        this.onGracePeriodExpired = onGracePeriodExpired;
        // Schedule the phi poller. Without this, slow backup failures (backup alive enough to
        // ack the occasional heartbeat but late enough that phi rises past threshold) would
        // never trigger a state transition — only outright replication failures would.
        if (phiPollInterval != null && !phiPollInterval.isZero()) {
            this.phiPollerTask =
                    scheduler.scheduleAtFixedRate(
                            this::pollPhi,
                            phiPollInterval.toMillis(),
                            phiPollInterval.toMillis(),
                            TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Runs on the scheduler. Two responsibilities:
     *
     * <ol>
     *   <li>While HEALTHY: trip DEGRADED if phi has risen past threshold (slow-failure case where
     *       the backup is alive enough to ack the occasional heartbeat but late enough that phi is
     *       rising).
     *   <li>While DEGRADED: drive periodic reconnect attempts, guaranteeing forward progress even
     *       when no new appends are arriving to call {@link #attemptReconnectAsync}.
     * </ol>
     *
     * <p>Package-visible so tests can drive it directly.
     */
    void pollPhi() {
        if (closed) {
            return;
        }
        if (state == State.HEALTHY) {
            if (detector.phi() > phiThreshold) {
                onPhiThresholdCrossed();
            }
        } else if (state == State.DEGRADED) {
            attemptReconnectAsync();
        }
    }

    public State state() {
        return state;
    }

    public PhiAccrualDetector detector() {
        return detector;
    }

    /** Current degradation window id, or {@code null} when HEALTHY. */
    public String currentWindowId() {
        return currentWindowId;
    }

    /** Number of events currently waiting for backup re-replay. */
    public int pendingRecoveryCount() {
        synchronized (lock) {
            return pendingRecovery.size();
        }
    }

    /**
     * How many times {@link #tryReconnect} closed an orphaned {@link ReplicationStreamClient} after
     * swapping in a fresh one. Each increment is a successful reconnect cycle that released the
     * underlying gRPC channel; persistent growth in production indicates frequent backup stalls
     * forcing reconnects.
     */
    public long reconnectClientClosedCount() {
        return reconnectClientClosed.get();
    }

    /**
     * Bind {@code onde.replication.client.closed.count} on {@code registry}, tagged with the given
     * {@code backupNodeId} so each primary→backup pair gets its own series. Optional — callers that
     * want to expose the metric must wire it explicitly; the underlying counter is always live.
     */
    public void registerMetrics(MeterRegistry registry, String backupNodeId) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(backupNodeId, "backupNodeId");
        Tags tags = Tags.of("backup_node_id", backupNodeId);
        Gauge.builder(
                        "onde.replication.client.closed.count",
                        this,
                        g -> (double) g.reconnectClientClosedCount())
                .description(
                        "Times this GracePeriodManager closed an orphaned ReplicationStreamClient"
                                + " after a reconnect. Climbs with frequent backup stalls; flat"
                                + " during steady-state replication.")
                .tags(tags)
                .register(registry);
    }

    /**
     * Process an event that has just been committed locally. Decides durability based on the
     * current state and either replicates synchronously, queues for later, or rejects.
     *
     * @return durability label to put on the {@code AppendResponse}
     * @throws WriteUnavailableException if {@link State#WRITE_BLOCKED}
     */
    public AppendResponse.Durability handleLocalCommit(OndeEvent event)
            throws WriteUnavailableException {
        if (closed) {
            throw new WriteUnavailableException("grace period manager is closed");
        }
        State snapshot = state;
        switch (snapshot) {
            case HEALTHY:
                return tryReplicateOrDegrade(event);
            case DEGRADED:
                queueForRecovery(event);
                attemptReconnectAsync();
                return AppendResponse.Durability.DEGRADED;
            case WRITE_BLOCKED:
                throw new WriteUnavailableException(
                        "primary entered WRITE_BLOCKED — backup unreachable past "
                                + gracePeriod.toMillis()
                                + "ms grace period");
            default:
                throw new IllegalStateException("unhandled state " + snapshot);
        }
    }

    /** External signal — typically called when phi crosses threshold from a polling task. */
    public void onPhiThresholdCrossed() {
        synchronized (lock) {
            if (state == State.HEALTHY) {
                transitionToDegraded();
            }
        }
    }

    /**
     * External signal — heartbeat round-trip succeeded. If we were degraded, try to drain the
     * pendingRecovery deque and transition back to HEALTHY.
     */
    public void onHeartbeatSucceeded() {
        detector.recordHeartbeat();
        if (state == State.DEGRADED) {
            attemptReconnectAsync();
        }
    }

    private AppendResponse.Durability tryReplicateOrDegrade(OndeEvent event)
            throws WriteUnavailableException {
        ReplicationStreamClient repl = replication.get();
        if (repl == null || repl.isFailed()) {
            // Already-broken stream — treat as a fresh failure and degrade.
            synchronized (lock) {
                if (state == State.HEALTHY) {
                    transitionToDegraded();
                }
            }
            queueForRecovery(event);
            attemptReconnectAsync();
            return AppendResponse.Durability.DEGRADED;
        }
        try {
            repl.replicateAndWaitAck(event)
                    .get(replicationTimeout.toMillis(), TimeUnit.MILLISECONDS);
            return AppendResponse.Durability.REGIONAL;
        } catch (TimeoutException | ExecutionException e) {
            synchronized (lock) {
                if (state == State.HEALTHY) {
                    transitionToDegraded();
                }
            }
            queueForRecovery(event);
            attemptReconnectAsync();
            return AppendResponse.Durability.DEGRADED;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new WriteUnavailableException("interrupted while awaiting ack", e);
        }
    }

    private void queueForRecovery(OndeEvent event) {
        synchronized (lock) {
            pendingRecovery.addLast(event);
            DegradationMetadata md =
                    DegradationMetadata.newBuilder()
                            .setDegradationWindowId(
                                    currentWindowId != null ? currentWindowId : "uninitialized")
                            .setDegradedAt(degradedAtMillis)
                            .build();
            cas.putDegradationEntry(event.hash(), md);
        }
    }

    private void transitionToDegraded() {
        // Caller must hold lock.
        state = State.DEGRADED;
        currentWindowId = UUID.randomUUID().toString();
        degradedAtMillis = clock.millis();
        gracePeriodTimer =
                scheduler.schedule(
                        this::transitionToWriteBlocked,
                        gracePeriod.toMillis(),
                        TimeUnit.MILLISECONDS);
    }

    private void transitionToWriteBlocked() {
        boolean transitioned = false;
        synchronized (lock) {
            if (state == State.DEGRADED) {
                state = State.WRITE_BLOCKED;
                transitioned = true;
            }
        }
        if (transitioned && onGracePeriodExpired != null) {
            try {
                onGracePeriodExpired.run();
            } catch (RuntimeException ignored) {
                // best-effort — caller's hook errors must not crash the scheduler
            }
        }
    }

    /**
     * Background-driven reconnect retry — used when {@code replayPending} fails mid-stream and the
     * producer might be quiescent (no new appends to drive {@code attemptReconnectAsync}). Periodic
     * phi-poll would also catch this, but a dedicated retry tightens recovery latency.
     */
    private void scheduleReconnectRetry() {
        if (closed) {
            return;
        }
        synchronized (lock) {
            if (state != State.DEGRADED) {
                return;
            }
            if (reconnectTimer != null && !reconnectTimer.isDone()) {
                return;
            }
            reconnectTimer = scheduler.schedule(this::tryReconnect, 500L, TimeUnit.MILLISECONDS);
        }
    }

    /** Schedule a reconnect attempt if one isn't already running. */
    private void attemptReconnectAsync() {
        if (closed || replicationFactory == null) {
            return;
        }
        synchronized (lock) {
            if (reconnectTimer != null && !reconnectTimer.isDone()) {
                return;
            }
            reconnectTimer = scheduler.schedule(this::tryReconnect, 100L, TimeUnit.MILLISECONDS);
        }
    }

    private void tryReconnect() {
        if (closed) {
            return;
        }
        ReplicationStreamClient fresh;
        try {
            fresh = replicationFactory.get();
        } catch (RuntimeException e) {
            // Reconnect failed — schedule another attempt. If the grace period expires
            // before we succeed, the timer above will force WRITE_BLOCKED.
            if (state == State.DEGRADED && !closed) {
                synchronized (lock) {
                    reconnectTimer =
                            scheduler.schedule(this::tryReconnect, 250L, TimeUnit.MILLISECONDS);
                }
            }
            return;
        }
        // Replay pending events through the fresh client. Order matters — the chain is built
        // in FIFO order on the primary so the backup MUST receive them in the same order.
        ReplicationStreamClient old = replication.getAndSet(fresh);
        // Close the old client unconditionally. The AtomicReference swap has already happened,
        // so no new work goes to it. In-flight work either completes (ignored, GPM watches the
        // new client) or fails (recovered via replayPending). Leaving it alive leaks the gRPC
        // ManagedChannel — sockets + Netty threads accumulate over a long-lived cluster with
        // periodic timeouts (prompt 02.10c follow-up).
        if (old != null) {
            try {
                old.close();
                reconnectClientClosed.incrementAndGet();
            } catch (RuntimeException ignored) {
                // best-effort — channel may already be torn down
            }
        }
        replayPending(fresh);
    }

    private void replayPending(ReplicationStreamClient repl) {
        // Snapshot the pending deque so we can replay outside the lock — the deque can grow
        // while we replay (concurrent appends are still landing on this manager) but those
        // new events go through tryReplicateOrDegrade and either succeed or re-queue.
        Deque<OndeEvent> snapshot;
        synchronized (lock) {
            snapshot = new ArrayDeque<>(pendingRecovery);
        }
        Iterator<OndeEvent> it = snapshot.iterator();
        while (it.hasNext()) {
            OndeEvent event = it.next();
            try {
                CompletableFuture<Void> future = repl.replicateAndWaitAck(event);
                future.get(replicationTimeout.toMillis(), TimeUnit.MILLISECONDS);
                long restoredAt = clock.millis();
                cas.markEventRestored(event.hash(), restoredAt);
                synchronized (lock) {
                    pendingRecovery.removeFirstOccurrence(event);
                }
            } catch (TimeoutException | ExecutionException | InterruptedException e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                // Replay failed mid-stream. Schedule another reconnect attempt — without this
                // the comment "next reconnect cycle will retry" would be aspirational only;
                // attemptReconnectAsync is normally driven by appends and a quiescent producer
                // wouldn't trigger another retry on its own.
                scheduleReconnectRetry();
                return;
            }
        }
        // Drained successfully — back to HEALTHY.
        synchronized (lock) {
            if (pendingRecovery.isEmpty() && state != State.WRITE_BLOCKED) {
                if (gracePeriodTimer != null) {
                    gracePeriodTimer.cancel(false);
                    gracePeriodTimer = null;
                }
                state = State.HEALTHY;
                currentWindowId = null;
                degradedAtMillis = 0L;
            }
        }
    }

    @Override
    public void close() {
        closed = true;
        synchronized (lock) {
            if (gracePeriodTimer != null) {
                gracePeriodTimer.cancel(false);
            }
            if (reconnectTimer != null) {
                reconnectTimer.cancel(false);
            }
            if (phiPollerTask != null) {
                phiPollerTask.cancel(false);
            }
        }
        scheduler.shutdownNow();
        ReplicationStreamClient repl = replication.getAndSet(null);
        if (repl != null) {
            try {
                repl.close();
            } catch (RuntimeException ignored) {
                // best-effort
            }
        }
    }

    /** Builder so the (many) optional knobs don't poison the constructor signature. */
    public static final class Builder {
        private CasStore cas;
        private PhiAccrualDetector detector = new PhiAccrualDetector();
        private Supplier<ReplicationStreamClient> replicationFactory;
        private ReplicationStreamClient initialReplication;
        private Duration gracePeriod = DEFAULT_GRACE_PERIOD;
        private Duration replicationTimeout = Duration.ofSeconds(5);
        private Duration phiPollInterval = DEFAULT_PHI_POLL_INTERVAL;
        private double phiThreshold = PhiAccrualDetector.DEFAULT_THRESHOLD;
        private Clock clock = Clock.systemUTC();
        private ScheduledExecutorService scheduler;
        private Runnable onGracePeriodExpired;

        public Builder cas(CasStore cas) {
            this.cas = cas;
            return this;
        }

        public Builder detector(PhiAccrualDetector detector) {
            this.detector = detector;
            return this;
        }

        public Builder replicationFactory(Supplier<ReplicationStreamClient> factory) {
            this.replicationFactory = factory;
            return this;
        }

        public Builder initialReplication(ReplicationStreamClient client) {
            this.initialReplication = client;
            return this;
        }

        public Builder gracePeriod(Duration gracePeriod) {
            this.gracePeriod =
                    io.onde.store.internal.ConfigValidation.requirePositive(
                            gracePeriod, "gracePeriod");
            return this;
        }

        public Builder replicationTimeout(Duration timeout) {
            this.replicationTimeout =
                    io.onde.store.internal.ConfigValidation.requirePositive(
                            timeout, "replicationTimeout");
            return this;
        }

        public Builder phiThreshold(double threshold) {
            this.phiThreshold = threshold;
            return this;
        }

        /**
         * How often the manager polls {@link PhiAccrualDetector#phi()} to detect a slow-failure
         * scenario where the backup is alive enough to occasionally heartbeat but late enough that
         * phi rises past threshold. Default is 100 ms — same cadence as the heartbeats. Pass {@link
         * Duration#ZERO} to disable polling (replication-failure-only triggering).
         */
        public Builder phiPollInterval(Duration interval) {
            this.phiPollInterval = interval;
            return this;
        }

        public Builder clock(Clock clock) {
            this.clock = clock;
            return this;
        }

        public Builder scheduler(ScheduledExecutorService scheduler) {
            this.scheduler = scheduler;
            return this;
        }

        /**
         * Hook fired exactly once when the grace-period timer trips this manager into {@link
         * State#WRITE_BLOCKED}. Used by the multi-backup cluster wiring (prompt 02.07b) to attempt
         * active-set reconfiguration before the cluster surfaces WRITE_BLOCKED.
         */
        public Builder onGracePeriodExpired(Runnable callback) {
            this.onGracePeriodExpired = callback;
            return this;
        }

        public GracePeriodManager build() {
            Objects.requireNonNull(cas, "cas");
            Objects.requireNonNull(detector, "detector");
            ScheduledExecutorService sched =
                    scheduler != null
                            ? scheduler
                            : Executors.newSingleThreadScheduledExecutor(
                                    r -> {
                                        Thread t = new Thread(r, "onde-grace-period");
                                        t.setDaemon(true);
                                        return t;
                                    });
            return new GracePeriodManager(
                    cas,
                    detector,
                    replicationFactory,
                    initialReplication,
                    gracePeriod,
                    replicationTimeout,
                    phiPollInterval,
                    phiThreshold,
                    clock,
                    sched,
                    onGracePeriodExpired);
        }
    }

    /** Reference to the marker hash used by tests that don't care which event is which. */
    static EventHash anyHash() {
        byte[] b = new byte[EventHash.LENGTH];
        return new EventHash(b);
    }
}
