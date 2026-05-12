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
package io.onde.store.internal.replication;

import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.onde.proto.AppendResponse;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.cas.CasStore;
import io.onde.store.cas.proto.ActiveSetMetadata;
import io.onde.store.internal.coordination.ActiveSet;
import io.onde.store.internal.coordination.ActiveSetManager;
import io.onde.store.replication.GracePeriodManager;
import io.onde.store.replication.ReplicationStreamClient;
import io.onde.store.replication.WriteUnavailableException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Per-primary fan-out replication manager (T6 §11.1, prompt 02.07). Owns one {@link
 * ReplicationStreamClient} and one {@link GracePeriodManager} per active backup, so each backup has
 * an <strong>independent</strong> degradation lifecycle (invariant I-3N-2). Composite durability is
 * the strict-AND of per-backup outcomes — REGIONAL only when every backup acked (invariant I-3N-1,
 * "never one-of-N quorum" per T23).
 *
 * <h2>Semantics summary</h2>
 *
 * <table>
 *   <caption>Cluster durability composition</caption>
 *   <tr><th>Per-backup outcomes</th><th>Cluster result</th></tr>
 *   <tr><td>All N HEALTHY + ack inside timeout</td><td>{@link AppendResponse.Durability#REGIONAL}</td></tr>
 *   <tr><td>≥ 1 in DEGRADED (queued for recovery)</td><td>{@link AppendResponse.Durability#DEGRADED}</td></tr>
 *   <tr><td>All N in WRITE_BLOCKED past grace period</td><td>throws {@link WriteUnavailableException}</td></tr>
 *   <tr><td>0 backups configured (cluster has no peers)</td><td>throws {@link WriteUnavailableException}</td></tr>
 * </table>
 *
 * <h2>Backward compatibility</h2>
 *
 * <p>Configured with a single backup, this manager produces durability values identical to a lone
 * {@link GracePeriodManager} — REGIONAL on healthy ack, DEGRADED on timeout, throw on grace-period
 * expiry. The two-node integration tests carry over unchanged via the existing {@link
 * io.onde.store.OndeNodeServer#startWithGracePeriod startWithGracePeriod} factory; the three-node
 * prompt 02.07 wiring uses {@link io.onde.store.OndeNodeServer#startWithMultiBackup}.
 */
public final class MultiBackupReplicationManager
        implements AutoCloseable, io.onde.store.replication.MultiBackupStatus {

    /** Default fan-out timeout — same budget as the single-backup case (5s). */
    public static final Duration DEFAULT_REPLICATION_TIMEOUT = Duration.ofSeconds(5);

    /** Default grace period before a missing backup tips the cluster into WRITE_BLOCKED. */
    public static final Duration DEFAULT_GRACE_PERIOD = GracePeriodManager.DEFAULT_GRACE_PERIOD;

    private final CasStore cas;
    private final String producerId;
    private final int shardId;
    private final Duration replicationTimeout;
    private final Duration gracePeriod;
    private final Map<String, BackupChannel> backups = new ConcurrentHashMap<>();
    private final Object membershipLock = new Object();

    /**
     * Counters for the per-event active-set provenance write (prompt 02.08b, I-AS-4 negative test).
     * Failures must be observable: a swallowed exception would leave events durable but their
     * provenance silently absent, and the gap would only surface during week 5 .owp generation —
     * far from the actual cause.
     */
    private final Counter metadataWriteSuccess;

    private final Counter metadataWriteFailure;

    /**
     * Optional {@link ActiveSetManager} (prompt 02.07b). When wired, per-backup grace-period expiry
     * triggers a CAS reconfiguration in etcd before the cluster ack semantics relax — invariant
     * I-AS-1, the contract that distinguishes active-set reconfiguration from quorum (T23). Null in
     * legacy 02.07 wirings.
     */
    private final ActiveSetManager activeSetManager;

    /**
     * Set when {@link ActiveSetManager#removeBackupFromActiveSet} returns false because the removal
     * would breach the minimum-replicas floor (invariant I-AS-2). Once set, every subsequent {@link
     * #replicateToAll} throws — the cluster has hit WRITE_BLOCKED and no write can honestly reach
     * REGIONAL.
     */
    private final AtomicBoolean clusterWriteBlocked = new AtomicBoolean(false);

    /**
     * Virtual-thread pool for parallel per-backup {@link GracePeriodManager#handleLocalCommit}
     * calls. Per-call latency is bounded by {@code replicationTimeout}; pool size is unbounded so a
     * slow backup never starves the others.
     */
    private final ExecutorService fanoutExecutor = Executors.newVirtualThreadPerTaskExecutor();

    /**
     * mTLS-enabled replication channel credentials. When non-null, every per-backup {@link
     * ManagedChannel} opened via {@link #channelFor(String)} attaches this {@link
     * io.grpc.netty.shaded.io.netty.handler.ssl.SslContext} (built via {@code
     * MtlsHandshake.clientContext()}). When null, the manager falls back to {@code usePlaintext()}
     * and emits a once-per-process stderr notice — appropriate for development clusters; risky for
     * production. D46 / LAUNCH.06 Item 1.
     */
    private final io.grpc.netty.shaded.io.netty.handler.ssl.SslContext replicationSslContext;

    private volatile boolean closed;

    public static Builder builder() {
        return new Builder();
    }

    private MultiBackupReplicationManager(
            CasStore cas,
            String producerId,
            int shardId,
            Duration replicationTimeout,
            Duration gracePeriod,
            ActiveSetManager activeSetManager,
            MeterRegistry meterRegistry,
            io.grpc.netty.shaded.io.netty.handler.ssl.SslContext replicationSslContext) {
        this.cas = cas;
        this.producerId = producerId;
        this.shardId = shardId;
        this.replicationTimeout = replicationTimeout;
        this.gracePeriod = gracePeriod;
        this.activeSetManager = activeSetManager;
        this.replicationSslContext = replicationSslContext;
        MeterRegistry registry = meterRegistry != null ? meterRegistry : new SimpleMeterRegistry();
        this.metadataWriteSuccess =
                Counter.builder("onde.metadata.active_set.write.success")
                        .description("Successful active-set metadata writes per event.")
                        .tag("producer_id", producerId)
                        .register(registry);
        this.metadataWriteFailure =
                Counter.builder("onde.metadata.active_set.write.failure")
                        .description(
                                "Failed active-set metadata writes per event — indicates"
                                        + " provenance gap for affected events.")
                        .tag("producer_id", producerId)
                        .register(registry);
        if (activeSetManager != null) {
            // Sync local membership against the etcd source of truth on every change. We never
            // auto-add (we don't know endpoints here); but we do auto-remove so a peer-driven
            // reconfiguration is reflected immediately, even before our local grace-expired
            // hook fires.
            activeSetManager.onActiveSetChange(this::syncRemovalsFromActiveSet);
        }
    }

    private void syncRemovalsFromActiveSet(ActiveSet snapshot) {
        if (closed) {
            return;
        }
        Set<String> desired = new HashSet<>(snapshot.backups());
        List<String> toRemove = new ArrayList<>();
        synchronized (membershipLock) {
            for (String present : backups.keySet()) {
                if (!desired.contains(present)) {
                    toRemove.add(present);
                }
            }
        }
        for (String id : toRemove) {
            removeBackup(id);
        }
    }

    /**
     * Send {@code event} to every active backup and compose their per-backup durability into a
     * single cluster-wide answer. Per-backup work runs in parallel on virtual threads — latency for
     * the slowest healthy backup gates the call.
     */
    public AppendResponse.Durability replicateToAll(OndeEvent event)
            throws WriteUnavailableException {
        if (closed) {
            throw new WriteUnavailableException("MultiBackupReplicationManager is closed");
        }
        Objects.requireNonNull(event, "event");
        if (clusterWriteBlocked.get()) {
            throw new WriteUnavailableException(
                    "cluster WRITE_BLOCKED: removing the failing backup would breach the"
                            + " minimum-replicas floor (invariant I-AS-2). Operator must"
                            + " provision a replacement via 'onde cluster add-backup'.");
        }
        // Snapshot the active set BEFORE the fan-out so the per-event metadata reflects the
        // exact set that produced the ack. Invariant I-AS-1: the active set is committed in
        // etcd before ack semantics relax.
        ActiveSet activeSnapshot =
                activeSetManager == null ? null : activeSetManager.currentActiveSet();
        List<BackupChannel> snapshot;
        synchronized (membershipLock) {
            snapshot = new ArrayList<>(backups.values());
        }
        if (snapshot.isEmpty()) {
            // Per I-3N-1 there is no honest "REGIONAL" without a backup. We refuse the write
            // rather than silently downgrading.
            throw new WriteUnavailableException(
                    "no active backups for "
                            + producerId
                            + "; per I-3N-1 a write cannot reach REGIONAL durability");
        }

        // Per-backup parallel fan-out. A backup already in WRITE_BLOCKED still gets the call
        // (handleLocalCommit will throw WriteUnavailableException for it) — we want to count
        // it as "blocked" rather than skipping it silently, so the composite logic below has
        // the right denominator.
        List<CompletableFuture<AppendResponse.Durability>> futures =
                new ArrayList<>(snapshot.size());
        for (BackupChannel backup : snapshot) {
            futures.add(
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return backup.manager.handleLocalCommit(event);
                                } catch (WriteUnavailableException e) {
                                    return null; // sentinel for "this backup is WRITE_BLOCKED"
                                }
                            },
                            fanoutExecutor));
        }
        try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                    .get(replicationTimeout.toMillis() * 2L, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            // The composite allOf-timeout fires when at least one per-backup task did not finish
            // within 2× replicationTimeout. Per-backup tasks swallow WriteUnavailableException
            // internally, so a TimeoutException here is the slowest backup running long, not a
            // semantic failure — surface as UNAVAILABLE so the caller can retry.
            throw new WriteUnavailableException(
                    "fan-out replication for "
                            + producerId
                            + " timed out after "
                            + (replicationTimeout.toMillis() * 2L)
                            + "ms",
                    e);
        } catch (ExecutionException e) {
            // A per-backup task threw an unchecked exception that escaped its inner try/catch
            // (a programming error in handleLocalCommit's contract or an OutOfMemoryError that
            // propagated). Surface to the caller with the underlying cause.
            throw new WriteUnavailableException(
                    "fan-out replication for " + producerId + " failed: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            // Restore the interrupt flag for the calling thread (Java concurrency contract) so
            // higher-level code can observe the interruption and abort cleanly.
            Thread.currentThread().interrupt();
            throw new WriteUnavailableException(
                    "interrupted while awaiting fan-out replication for " + producerId, e);
        } catch (RuntimeException e) {
            // Defensive arm for unexpected runtime failures inside CompletableFuture machinery
            // (rejected execution after fanoutExecutor shutdown, CancellationException from a
            // racing close, etc.). Surface so the caller doesn't observe a silent partial fan-out.
            throw new WriteUnavailableException(
                    "fan-out replication for "
                            + producerId
                            + " failed unexpectedly: "
                            + e.getMessage()
                            + " ("
                            + e.getClass().getSimpleName()
                            + ")",
                    e);
        }

        int blockedCount = 0;
        boolean anyDegraded = false;
        for (CompletableFuture<AppendResponse.Durability> f : futures) {
            AppendResponse.Durability d = f.getNow(null);
            if (d == null) {
                blockedCount++;
            } else if (d == AppendResponse.Durability.DEGRADED) {
                anyDegraded = true;
            }
        }
        if (blockedCount == snapshot.size()) {
            throw new WriteUnavailableException(
                    "all "
                            + snapshot.size()
                            + " backups for "
                            + producerId
                            + " are WRITE_BLOCKED past grace period");
        }
        AppendResponse.Durability durability =
                (anyDegraded || blockedCount > 0)
                        ? AppendResponse.Durability.DEGRADED
                        : AppendResponse.Durability.REGIONAL;
        // Provenance: record the active set in force at write time (invariant I-AS-4). Best
        // effort — losing this metadata does not invalidate the event itself, only the future
        // .owp witness's ability to enumerate the committing nodes.
        recordActiveSetMetadata(event, activeSnapshot);
        return durability;
    }

    private void recordActiveSetMetadata(OndeEvent event, ActiveSet activeSnapshot) {
        if (activeSnapshot == null) {
            return;
        }
        try {
            ActiveSetMetadata md =
                    ActiveSetMetadata.newBuilder()
                            .setActiveSetGeneration(activeSnapshot.generation())
                            .setPrimaryNodeId(activeSnapshot.primary())
                            .addAllBackupNodeIds(activeSnapshot.backups())
                            .setMinReplicas(activeSnapshot.minReplicas())
                            .build();
            cas.putActiveSetMetadata(event.hash(), md);
            metadataWriteSuccess.increment();
        } catch (RuntimeException ex) {
            // Provenance is operational metadata, not part of I1. The event itself is durable
            // (already in segment + replicated) so we MUST NOT rethrow — that would create
            // segment/metadata inconsistency. But we MUST surface the failure so the operator
            // sees it before the week-5 verifier flags missing provenance.
            metadataWriteFailure.increment();
            System.err.printf(
                    "[mbrm] failed to record active-set metadata for event %s (generation=%d):"
                            + " %s. Event is committed to chain but provenance is missing —"
                            + " verifier will flag this.%n",
                    event.hash().toHex(), activeSnapshot.generation(), ex.getMessage());
        }
    }

    /** Cumulative count of successful per-event metadata writes. Test-visible. */
    public long metadataWriteSuccessCount() {
        return (long) metadataWriteSuccess.count();
    }

    /** Cumulative count of failed per-event metadata writes. Test-visible. */
    public long metadataWriteFailureCount() {
        return (long) metadataWriteFailure.count();
    }

    /**
     * Add a new backup to the fan-out. Idempotent — adding an id that's already present is a no-op.
     * Invoked by:
     *
     * <ul>
     *   <li>Initial cluster bootstrap — once per peer at startup
     *   <li>The {@link io.onde.store.internal.coordination.BackupPromoter} callback after winning
     *       the primary CAS, for every node remaining in the etcd backup list
     * </ul>
     */
    public void addBackup(String nodeId, String endpoint) {
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(endpoint, "endpoint");
        if (closed) {
            return;
        }
        synchronized (membershipLock) {
            if (backups.containsKey(nodeId)) {
                return;
            }
            BackupChannel ch = openBackup(nodeId, endpoint);
            backups.put(nodeId, ch);
        }
    }

    private BackupChannel openBackup(String nodeId, String endpoint) {
        // Initial channel + client, owned by the GPM via initialReplication.
        ManagedChannel initialChannel = channelFor(endpoint);
        ReplicationStreamClient initialClient =
                ReplicationStreamClient.connect(initialChannel, producerId, shardId);
        // Reconnect path: GPM calls this Supplier to open a fresh channel + client when the
        // existing one fails. Each fresh client owns its own channel and closes it on close().
        Runnable graceExpiredHook =
                activeSetManager == null ? null : () -> handleGracePeriodExpired(nodeId);
        GracePeriodManager gpm =
                GracePeriodManager.builder()
                        .cas(cas)
                        .replicationFactory(
                                () ->
                                        ReplicationStreamClient.connect(
                                                channelFor(endpoint), producerId, shardId))
                        .initialReplication(initialClient)
                        .gracePeriod(gracePeriod)
                        .replicationTimeout(replicationTimeout)
                        .onGracePeriodExpired(graceExpiredHook)
                        .build();
        return new BackupChannel(nodeId, endpoint, gpm);
    }

    /**
     * Invoked by a per-backup {@link GracePeriodManager} the moment its grace timer trips it into
     * WRITE_BLOCKED. Tries to atomically remove the backup from the active set in etcd (invariant
     * I-AS-3). On success the backup is dropped from the local map and subsequent writes resume
     * REGIONAL with the smaller active set. On failure (would breach the minimum-replicas floor —
     * invariant I-AS-2) the cluster-wide WRITE_BLOCKED flag is set so the next {@link
     * #replicateToAll} call refuses the write.
     */
    private void handleGracePeriodExpired(String nodeId) {
        if (closed || activeSetManager == null) {
            return;
        }
        boolean reconfigured = activeSetManager.removeBackupFromActiveSet(nodeId);
        if (reconfigured) {
            removeBackup(nodeId);
        } else {
            clusterWriteBlocked.set(true);
        }
    }

    /** Drop a backup from the fan-out — its GPM is closed before being forgotten. */
    public void removeBackup(String nodeId) {
        Objects.requireNonNull(nodeId, "nodeId");
        BackupChannel removed;
        synchronized (membershipLock) {
            removed = backups.remove(nodeId);
        }
        if (removed != null) {
            try {
                removed.manager.close();
            } catch (RuntimeException ignored) {
                // best-effort — we are removing it because it failed permanently anyway
            }
        }
    }

    /** Number of backups currently in HEALTHY state — drives the cluster-health gauge. */
    public int healthyBackupCount() {
        int n = 0;
        for (BackupChannel b : backups.values()) {
            if (b.manager.state() == GracePeriodManager.State.HEALTHY) {
                n++;
            }
        }
        return n;
    }

    /** Total number of backups configured (any state). */
    public int activeBackupCount() {
        return backups.size();
    }

    /** Number of replication streams open right now — equals {@link #activeBackupCount()}. */
    public int replicationStreamCount() {
        return backups.size();
    }

    /** Snapshot of every backup's per-state. Intended for tests + debug dumps. */
    public Map<String, GracePeriodManager.State> backupStates() {
        Map<String, GracePeriodManager.State> out = new java.util.LinkedHashMap<>();
        for (BackupChannel b : backups.values()) {
            out.put(b.nodeId, b.manager.state());
        }
        return out;
    }

    /** Looks up the per-backup GPM for {@code nodeId}, or {@code null} if unknown. */
    public GracePeriodManager managerFor(String nodeId) {
        BackupChannel ch = backups.get(nodeId);
        return ch == null ? null : ch.manager;
    }

    /** Endpoints currently registered in the manager — handy for assertions. */
    public Collection<String> backupNodeIds() {
        return List.copyOf(backups.keySet());
    }

    /** True iff the cluster has hit the minimum-replicas floor and refuses further writes. */
    public boolean isClusterWriteBlocked() {
        return clusterWriteBlocked.get();
    }

    /** Active-set manager attached to this MBRM, or {@code null} for legacy 02.07 wirings. */
    public ActiveSetManager activeSetManager() {
        return activeSetManager;
    }

    @Override
    public void close() {
        closed = true;
        synchronized (membershipLock) {
            for (BackupChannel ch : backups.values()) {
                try {
                    ch.manager.close();
                } catch (RuntimeException ignored) {
                    // best-effort
                }
            }
            backups.clear();
        }
        fanoutExecutor.shutdownNow();
    }

    // Package-private for testability — MultiBackupReplicationManagerSslContextTest
    // asserts that an mTLS-configured manager produces a TLS-equipped channel while a
    // null-sslContext manager produces a plaintext channel + emits the stderr notice.
    ManagedChannel channelFor(String endpoint) {
        // Endpoints arrive as "host:port". gRPC's NettyChannelBuilder can take either an
        // explicit host+port or the combined target string — using forTarget() keeps the
        // parsing in one place and matches the format we publish via registerNodeEndpoint.
        NettyChannelBuilder builder = NettyChannelBuilder.forTarget(endpoint);
        if (replicationSslContext != null) {
            // mTLS-enabled cluster: present the local node cert and verify the peer's cert
            // through the NodeTrustStore-backed trust manager (same SslContext primitives the
            // server side uses via MtlsHandshake.clientContext()). D46 / LAUNCH.06 Item 1.
            return builder.sslContext(replicationSslContext).build();
        }
        // tlsEnabled=false → plaintext fallback. Mirrors the OndeNodeServer.start() server-side
        // stderr notice so a production deployment doesn't accidentally launch unencrypted
        // replication. The notice fires once per process via the static once-only latch.
        warnPlaintextReplicationOnce();
        return builder.usePlaintext().build();
    }

    /**
     * Process-wide once-only stderr notice when a replication channel is opened in plaintext.
     * Matches the OndeNodeServer.start() server-side `[mtls]` notice idiom so operators see a
     * single coordinated warning rather than per-backup spam.
     */
    private static final java.util.concurrent.atomic.AtomicBoolean PLAINTEXT_NOTICE_FIRED =
            new java.util.concurrent.atomic.AtomicBoolean(false);

    private static void warnPlaintextReplicationOnce() {
        if (PLAINTEXT_NOTICE_FIRED.compareAndSet(false, true)) {
            System.err.println(
                    "[mtls] replication channel opened in PLAINTEXT — replicationSslContext was"
                            + " not provided to MultiBackupReplicationManager.Builder.sslContext(...)."
                            + " Production deployments should pass MtlsHandshake.clientContext() so"
                            + " inter-node replication is encrypted end-to-end.");
        }
    }

    /** One backup's worth of state — a node id, its endpoint, and the GPM driving it. */
    private static final class BackupChannel {
        final String nodeId;
        final String endpoint;
        final GracePeriodManager manager;

        BackupChannel(String nodeId, String endpoint, GracePeriodManager manager) {
            this.nodeId = nodeId;
            this.endpoint = endpoint;
            this.manager = manager;
        }
    }

    /** Builder mirrors the GracePeriodManager builder so call sites stay readable. */
    public static final class Builder {
        private CasStore cas;
        private String producerId;
        private int shardId;
        private Duration replicationTimeout = DEFAULT_REPLICATION_TIMEOUT;
        private Duration gracePeriod = DEFAULT_GRACE_PERIOD;
        private ActiveSetManager activeSetManager;
        private MeterRegistry meterRegistry;
        private io.grpc.netty.shaded.io.netty.handler.ssl.SslContext replicationSslContext;

        public Builder cas(CasStore cas) {
            this.cas = cas;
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

        public Builder replicationTimeout(Duration timeout) {
            this.replicationTimeout =
                    io.onde.store.internal.ConfigValidation.requirePositive(
                            timeout, "replicationTimeout");
            return this;
        }

        public Builder gracePeriod(Duration gracePeriod) {
            this.gracePeriod =
                    io.onde.store.internal.ConfigValidation.requirePositive(
                            gracePeriod, "gracePeriod");
            return this;
        }

        /**
         * Attach an {@link ActiveSetManager} to enable prompt-02.07b semantics: per-backup
         * grace-period expiry triggers atomic active-set reconfiguration in etcd, and per-event
         * active-set metadata is recorded in {@link CasStore#putActiveSetMetadata}. Leave {@code
         * null} for legacy 02.07 fan-out (membership stays static).
         */
        public Builder activeSetManager(ActiveSetManager activeSetManager) {
            this.activeSetManager = activeSetManager;
            return this;
        }

        /**
         * Bind the per-event metadata counters ({@code
         * onde.metadata.active_set.write.success/failure}) to this registry. Optional; defaults to
         * a fresh {@link SimpleMeterRegistry} so the counters are still incrementable for {@link
         * MultiBackupReplicationManager#metadataWriteSuccessCount()} / {@link
         * MultiBackupReplicationManager#metadataWriteFailureCount()} reads.
         */
        public Builder meterRegistry(MeterRegistry meterRegistry) {
            this.meterRegistry = meterRegistry;
            return this;
        }

        /**
         * Attach the mTLS {@code SslContext} used for every per-backup replication channel opened
         * by this manager. Pass {@code MtlsHandshake.clientContext()} for production clusters; pass
         * {@code null} (the default) for development / test deployments that run plaintext. Leaving
         * this unset on a production cluster will fire a one-time stderr notice at first channel
         * open. D46 / LAUNCH.06 Item 1.
         */
        public Builder sslContext(io.grpc.netty.shaded.io.netty.handler.ssl.SslContext ctx) {
            this.replicationSslContext = ctx;
            return this;
        }

        public MultiBackupReplicationManager build() {
            Objects.requireNonNull(cas, "cas");
            Objects.requireNonNull(producerId, "producerId");
            return new MultiBackupReplicationManager(
                    cas,
                    producerId,
                    shardId,
                    replicationTimeout,
                    gracePeriod,
                    activeSetManager,
                    meterRegistry,
                    replicationSslContext);
        }
    }
}
