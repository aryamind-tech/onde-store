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

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.store.health.DiskSpaceGuard;
import io.onde.store.health.NodeHealthState;
import io.onde.store.internal.BackupNodeServiceImpl;
import io.onde.store.internal.read.PullHandler;
import io.onde.store.producer.ProducerContext;
import io.onde.store.read.ReadCache;
import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * gRPC node server in the backup role (T6 §11.1). Owns one follower {@link ProducerContext} (no
 * client appends — only replicated events from the primary's {@link
 * io.onde.store.replication.ReplicationStreamClient}) and exposes a {@link BackupNodeServiceImpl}
 * on {@link #port()}.
 *
 * <p>Mirrors {@link OndeNodeServer}'s lifecycle: virtual-thread executor, graceful shutdown within
 * the configured timeout, AutoCloseable. The split into two server classes is deliberate — the role
 * transition is easier to reason about with two distinct types than with a runtime {@code Mode}
 * flag. After {@link #promote()} (driven by {@link
 * io.onde.store.internal.coordination.BackupPromoter} on CAS win), the service flips its
 * append/pull paths into primary-mode and, if a {@link
 * io.onde.store.internal.replication.MultiBackupReplicationManager} has been attached via {@link
 * #attachMultiBackup}, fans subsequent writes out to the remaining backups (T6 §11.1, prompt
 * 02.07).
 */
public final class BackupNodeServer implements AutoCloseable {

    /** Default graceful-shutdown timeout. Matches the prompt's 5-second SLO. */
    public static final Duration DEFAULT_SHUTDOWN_TIMEOUT = Duration.ofSeconds(5);

    private final OndeNodeServerConfig config;
    private final ProducerContext follower;
    private final HybridLogicalClock clock;
    private final BackupNodeServiceImpl service;
    private final ReadCache readCache;
    private final NodeHealthState nodeHealth;
    private final DiskSpaceGuard diskSpaceGuard;
    private final ScheduledExecutorService healthScheduler;
    private final MeterRegistry meterRegistry;
    private final ExecutorService handlerExecutor;
    private final Server grpcServer;
    private volatile boolean closed;

    private BackupNodeServer(
            OndeNodeServerConfig config,
            ProducerContext follower,
            HybridLogicalClock clock,
            BackupNodeServiceImpl service,
            ReadCache readCache,
            NodeHealthState nodeHealth,
            DiskSpaceGuard diskSpaceGuard,
            ScheduledExecutorService healthScheduler,
            MeterRegistry meterRegistry,
            ExecutorService handlerExecutor,
            Server grpcServer) {
        this.config = config;
        this.follower = follower;
        this.clock = clock;
        this.service = service;
        this.readCache = readCache;
        this.nodeHealth = nodeHealth;
        this.diskSpaceGuard = diskSpaceGuard;
        this.healthScheduler = healthScheduler;
        this.meterRegistry = meterRegistry;
        this.handlerExecutor = handlerExecutor;
        this.grpcServer = grpcServer;
    }

    /** Flip this backup into primary mode — accepts client appends from now on. */
    public void promote() {
        service.promote();
    }

    /** Whether this backup has been promoted to primary. */
    public boolean isPromoted() {
        return service.isPromoted();
    }

    /**
     * Attach a {@link io.onde.store.internal.replication.MultiBackupReplicationManager} that takes
     * effect once this node has been {@link #promote() promoted}. Wired by the cluster-aware
     * promotion callback so the just-promoted primary can fan-out subsequent writes to the
     * remaining backups (T6 §11.1, prompt 02.07).
     */
    public io.onde.store.internal.replication.MultiBackupReplicationManager attachMultiBackup(
            io.onde.store.internal.replication.MultiBackupReplicationManager mbrm) {
        return service.attachMultiBackup(mbrm);
    }

    /** The multi-backup replication manager currently attached, or {@code null}. */
    public io.onde.store.internal.replication.MultiBackupReplicationManager multiBackup() {
        return service.multiBackup();
    }

    public static BackupNodeServer start(OndeNodeServerConfig config) throws IOException {
        Objects.requireNonNull(config, "config");
        if (config.tlsEnabled()) {
            throw new IllegalStateException(
                    "TLS support is not yet wired up — set tlsEnabled=false for dev or wait"
                            + " for the mTLS prompt");
        }

        // Operational guards (prompt 02.10, Gap A) — created BEFORE the producer so the
        // corruption listener flows through to every OndeSegment opened by the follower. This
        // mirrors OndeNodeServer.start so backups have parity with primaries.
        NodeHealthState nodeHealth = new NodeHealthState();
        ProducerContext follower =
                ProducerContext.open(
                        config.dataDir(),
                        config.producerId(),
                        config.shardId(),
                        config.segmentSize(),
                        config.keyPair(),
                        ProducerContext.DEFAULT_FSYNC_MODE,
                        ProducerContext.DEFAULT_BATCH_SIZE,
                        nodeHealth.asCorruptionListener());

        HybridLogicalClock clock = new HybridLogicalClock();
        // Reads served by the backup (post-promotion) go through the same read cache as the
        // primary's. Built up-front so the moment promote() flips the role flag, pulls are
        // already cache-warmable.
        ReadCache readCache =
                ReadCache.create(
                        follower.segments(), follower.cas(), config.producerId(), config.shardId());
        PullHandler pullHandler = new PullHandler(follower, readCache);

        ScheduledExecutorService healthScheduler =
                Executors.newSingleThreadScheduledExecutor(
                        r -> {
                            Thread t = new Thread(r, "onde-backup-health-" + config.nodeId());
                            t.setDaemon(true);
                            return t;
                        });
        DiskSpaceGuard diskSpaceGuard =
                DiskSpaceGuard.create(
                                config.dataDir(),
                                DiskSpaceGuard.DEFAULT_CHECK_INTERVAL,
                                healthScheduler)
                        .start();

        MeterRegistry meterRegistry = new SimpleMeterRegistry();
        // JVM-level binders (LAUNCH.07 Gap 11.1). Mirrors OndeNodeServer.start() so primary
        // and backup expose the same JVM-observability surface — GC, heap, threads,
        // classloaders, CPU, uptime.
        new io.micrometer.core.instrument.binder.jvm.JvmGcMetrics().bindTo(meterRegistry);
        new io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics().bindTo(meterRegistry);
        new io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics().bindTo(meterRegistry);
        new io.micrometer.core.instrument.binder.jvm.ClassLoaderMetrics().bindTo(meterRegistry);
        new io.micrometer.core.instrument.binder.system.ProcessorMetrics().bindTo(meterRegistry);
        new io.micrometer.core.instrument.binder.system.UptimeMetrics().bindTo(meterRegistry);
        diskSpaceGuard.registerMetrics(meterRegistry, config.nodeId());
        nodeHealth.registerMetrics(meterRegistry, config.nodeId());
        registerHlcMetrics(meterRegistry, clock, config.nodeId());

        BackupNodeServiceImpl service =
                new BackupNodeServiceImpl(
                        follower, clock, config.nodeId(), pullHandler, diskSpaceGuard, nodeHealth);
        // Hash-mismatch counter (prompt 02.10, Gap D) — pulled from the service's atomic so
        // the metric reads the live value without coupling the service to Micrometer.
        Gauge.builder(
                        "onde.replication.hash_mismatch.count",
                        service,
                        s -> (double) s.replicationHashMismatchCount())
                .description(
                        "Events received via replication whose wire-stamped hash did not match"
                                + " the recomputed preimage hash. Network corruption or malicious"
                                + " producer suspected when non-zero.")
                .tag("node_id", config.nodeId())
                .register(meterRegistry);

        ExecutorService handlerExecutor = Executors.newVirtualThreadPerTaskExecutor();

        Server grpcServer;
        try {
            grpcServer =
                    NettyServerBuilder.forPort(config.port())
                            .addService(service)
                            .executor(handlerExecutor)
                            .build()
                            .start();
        } catch (IOException | RuntimeException e) {
            handlerExecutor.shutdownNow();
            try {
                diskSpaceGuard.close();
            } catch (RuntimeException ignored) {
                // best-effort during a failure-cleanup path
            }
            healthScheduler.shutdownNow();
            try {
                follower.close();
            } catch (IOException closeFail) {
                e.addSuppressed(closeFail);
            }
            throw e;
        }
        return new BackupNodeServer(
                config,
                follower,
                clock,
                service,
                readCache,
                nodeHealth,
                diskSpaceGuard,
                healthScheduler,
                meterRegistry,
                handlerExecutor,
                grpcServer);
    }

    /** Backup-side node-health state. */
    public NodeHealthState nodeHealth() {
        return nodeHealth;
    }

    /** Backup-side disk-space guard. */
    public DiskSpaceGuard diskSpaceGuard() {
        return diskSpaceGuard;
    }

    /** Backup-side meter registry — exposes disk + node-health + hash-mismatch metrics. */
    public MeterRegistry meterRegistry() {
        return meterRegistry;
    }

    /** The read cache backing this backup's pull handler (used post-promotion). */
    public ReadCache readCache() {
        return readCache;
    }

    /**
     * Register {@code onde.hlc.physical_skew_nanos} and {@code onde.hlc.backward_jump_count} on
     * {@code registry} so operators see HLC anomalies (NTP corrections, drift) for this node.
     * Shared between primary and backup servers; package-private so {@link OndeNodeServer} can call
     * the same helper.
     */
    static void registerHlcMetrics(
            MeterRegistry registry, HybridLogicalClock clock, String nodeId) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(clock, "clock");
        Objects.requireNonNull(nodeId, "nodeId");
        Gauge.builder("onde.hlc.physical_skew_nanos", clock, c -> (double) c.lastClockSkewNanos())
                .description(
                        "Most recent (HLC physical millis - wall millis) * 1e6, in nanoseconds."
                                + " Persistently large positive values mean wall-clock is drifting"
                                + " slow against the HLC.")
                .tag("node_id", nodeId)
                .register(registry);
        Gauge.builder("onde.hlc.backward_jump_count", clock, c -> (double) c.backwardJumpCount())
                .description(
                        "Wall-clock backward jumps observed by the HLC. Each NTP step-correction"
                                + " or VM live-migration that lands us in the past increments this"
                                + " counter once.")
                .tag("node_id", nodeId)
                .register(registry);
    }

    public int port() {
        return grpcServer.getPort();
    }

    public OndeNodeServerConfig config() {
        return config;
    }

    /** The follower's ProducerContext — exposed for tests that read backup state directly. */
    public ProducerContext follower() {
        return follower;
    }

    public HybridLogicalClock clock() {
        return clock;
    }

    public void awaitTermination() throws InterruptedException {
        grpcServer.awaitTermination();
    }

    public synchronized void shutdownGracefully(Duration timeout)
            throws InterruptedException, IOException {
        if (closed) {
            return;
        }
        closed = true;
        Objects.requireNonNull(timeout, "timeout");

        IOException firstFailure = null;
        grpcServer.shutdown();
        boolean drained = grpcServer.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS);
        if (!drained) {
            grpcServer.shutdownNow();
            grpcServer.awaitTermination(1, TimeUnit.SECONDS);
        }
        handlerExecutor.shutdown();
        if (!handlerExecutor.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
            handlerExecutor.shutdownNow();
        }
        if (diskSpaceGuard != null) {
            try {
                diskSpaceGuard.close();
            } catch (RuntimeException e) {
                if (firstFailure == null) {
                    firstFailure = new IOException("DiskSpaceGuard close failed", e);
                }
            }
        }
        if (healthScheduler != null) {
            healthScheduler.shutdownNow();
        }
        if (readCache != null) {
            try {
                readCache.close();
            } catch (RuntimeException e) {
                if (firstFailure == null) {
                    firstFailure = new IOException("ReadCache close failed", e);
                }
            }
        }
        try {
            follower.close();
        } catch (IOException e) {
            if (firstFailure == null) {
                firstFailure = e;
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    @Override
    public void close() throws IOException {
        try {
            shutdownGracefully(DEFAULT_SHUTDOWN_TIMEOUT);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while shutting down", e);
        }
    }
}
