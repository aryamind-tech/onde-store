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
import io.onde.protocol.event.EventHash;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.store.anchor.DefaultStoreAnchorEmitter;
import io.onde.store.anchor.DefaultStoreChainHeadProvider;
import io.onde.store.anchor.HttpStoreTsaClient;
import io.onde.store.anchor.StoreAnchorEmitter;
import io.onde.store.anchor.StoreChainHeadProvider;
import io.onde.store.anchor.StoreTimeAnchorScheduler;
import io.onde.store.anchor.StoreTimeAnchoringConfig;
import io.onde.store.anchor.StoreTsaClient;
import io.onde.store.coordination.ActiveSetMembershipCheck;
import io.onde.store.coordination.CoordinationStore;
import io.onde.store.coordination.PrimarySelfCheck;
import io.onde.store.health.DiskSpaceGuard;
import io.onde.store.health.NodeHealthState;
import io.onde.store.internal.OndeNodeServiceImpl;
import io.onde.store.internal.coordination.ActiveSetManager;
import io.onde.store.internal.migration.MigrationRegistry;
import io.onde.store.internal.migration.OndeMigrationServiceImpl;
import io.onde.store.internal.read.PullHandler;
import io.onde.store.internal.replication.MultiBackupReplicationManager;
import io.onde.store.producer.ProducerContext;
import io.onde.store.read.ReadCache;
import io.onde.store.replication.GracePeriodManager;
import io.onde.store.replication.ReplicationStreamClient;
import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * gRPC node server. Owns one {@link ProducerContext} (single-shard for now), exposes the {@link
 * OndeNodeServiceImpl} on {@link #port()}, and runs every request handler on a virtual thread (Java
 * 21 {@code Executors.newVirtualThreadPerTaskExecutor}).
 *
 * <h2>Lifecycle</h2>
 *
 * <ol>
 *   <li>{@link #start(OndeNodeServerConfig)} — opens the producer, builds the Netty gRPC server,
 *       binds to the configured port (0 = auto), starts accepting requests.
 *   <li>{@link #shutdownGracefully(Duration)} (or {@link #close()}) — refuses new requests, waits
 *       up to {@code timeout} for in-flight handlers to finish, flushes the producer and CAS WAL,
 *       releases native resources.
 * </ol>
 *
 * <h2>TLS</h2>
 *
 * <p>When {@link OndeNodeServerConfig#tlsEnabled()} is {@code true} the server builds (or loads) a
 * self-signed ECDSA P-256 X.509 cert at {@code {dataDir}/keys/node.crt} per D46.1, opens the
 * node-trust log under {@code {dataDir}/node-trust/} per D46.3, and configures the gRPC server's
 * Netty {@code SslContext} via {@link io.onde.store.internal.crypto.MtlsHandshake} (D46, prompt
 * 09.10). When {@code false}, plaintext gRPC is used and a warning is emitted on stderr.
 */
public final class OndeNodeServer implements AutoCloseable {

    /** Default graceful-shutdown timeout. Matches the prompt's 5-second SLO. */
    public static final Duration DEFAULT_SHUTDOWN_TIMEOUT = Duration.ofSeconds(5);

    /** Maximum events scanned by the startup metadata-coverage audit (prompt 02.08b). */
    public static final int STARTUP_AUDIT_MAX_EVENTS = 1000;

    private final OndeNodeServerConfig config;
    private final ProducerContext producer;
    private final HybridLogicalClock clock;
    private final GracePeriodManager gracePeriod;
    private final MultiBackupReplicationManager multiBackup;
    private final ReadCache readCache;
    private final NodeHealthState nodeHealth;
    private final DiskSpaceGuard diskSpaceGuard;
    private final ScheduledExecutorService healthScheduler;
    private final MeterRegistry meterRegistry;

    /**
     * Most recent count from the startup metadata-coverage audit (prompt 02.08b). Bound to the
     * {@code onde.metadata.active_set.gap_count} gauge so operators see the count without grepping
     * logs.
     */
    private volatile int activeSetMetadataGapCount;

    private final ExecutorService handlerExecutor;
    private final Server grpcServer;
    private final StoreTimeAnchorScheduler timeAnchorScheduler;
    private volatile boolean closed;

    private OndeNodeServer(
            OndeNodeServerConfig config,
            ProducerContext producer,
            HybridLogicalClock clock,
            GracePeriodManager gracePeriod,
            MultiBackupReplicationManager multiBackup,
            ReadCache readCache,
            NodeHealthState nodeHealth,
            DiskSpaceGuard diskSpaceGuard,
            ScheduledExecutorService healthScheduler,
            MeterRegistry meterRegistry,
            int activeSetMetadataGapCount,
            ExecutorService handlerExecutor,
            Server grpcServer,
            StoreTimeAnchorScheduler timeAnchorScheduler) {
        this.config = config;
        this.producer = producer;
        this.clock = clock;
        this.gracePeriod = gracePeriod;
        this.multiBackup = multiBackup;
        this.readCache = readCache;
        this.nodeHealth = nodeHealth;
        this.diskSpaceGuard = diskSpaceGuard;
        this.healthScheduler = healthScheduler;
        this.meterRegistry = meterRegistry;
        this.activeSetMetadataGapCount = activeSetMetadataGapCount;
        this.handlerExecutor = handlerExecutor;
        this.grpcServer = grpcServer;
        this.timeAnchorScheduler = timeAnchorScheduler;
    }

    /**
     * Build, start, and return a running node server. The returned instance is responsible for the
     * {@link ProducerContext} it opened — closing the server closes the producer.
     */
    public static OndeNodeServer start(OndeNodeServerConfig config) throws IOException {
        return start(config, null, null, null, null);
    }

    /**
     * Variant accepting a custom {@link StoreTsaClient} for the bundled time-anchor scheduler. The
     * primary use is integration tests that wire a mock TSA (no real network) — production
     * deployments use the JDK-HTTP {@link HttpStoreTsaClient} via {@link
     * #start(OndeNodeServerConfig)}.
     */
    public static OndeNodeServer startWithTsaClient(
            OndeNodeServerConfig config, StoreTsaClient tsaClient) throws IOException {
        return start(config, null, null, null, null, null, null, tsaClient);
    }

    /**
     * Start a primary with a simple SYNC replication client (no DEGRADED handling). Pass {@code
     * null} for single-node deployments. For full T6 §11.1 grace-period semantics, use {@link
     * #startWithGracePeriod(OndeNodeServerConfig, Function)} instead.
     */
    public static OndeNodeServer start(
            OndeNodeServerConfig config, ReplicationStreamClient replication) throws IOException {
        return start(config, replication, null, null, null);
    }

    /**
     * Start a primary backed by the full {@link GracePeriodManager} state machine. The factory is
     * invoked once with the just-opened {@link ProducerContext} so the manager can grab the
     * producer's CasStore (needed for cf_degradation writes) without RocksDB lock contention. The
     * manager is owned by the returned server — closing the server closes it.
     */
    public static OndeNodeServer startWithGracePeriod(
            OndeNodeServerConfig config,
            Function<ProducerContext, GracePeriodManager> managerFactory)
            throws IOException {
        return start(
                config, null, Objects.requireNonNull(managerFactory, "managerFactory"), null, null);
    }

    /**
     * Start a primary with the etcd-backed fencing-token self-check (T6 §10.2). Refuses writes when
     * etcd shows a generation newer than {@code selfCheck.expectedGeneration}.
     */
    public static OndeNodeServer startWithSelfCheck(
            OndeNodeServerConfig config,
            ReplicationStreamClient replication,
            PrimarySelfCheck selfCheck)
            throws IOException {
        return start(config, replication, null, null, selfCheck);
    }

    /**
     * Start a primary backed by a {@link MultiBackupReplicationManager} — the prompt-02.07
     * three-active-node wiring. The factory is invoked once with the just-opened {@link
     * ProducerContext} so the manager can grab the producer's {@link io.onde.store.cas.CasStore}
     * for per-backup degradation tracking. The MBRM is owned by the returned server (closed on
     * shutdown).
     */
    public static OndeNodeServer startWithMultiBackup(
            OndeNodeServerConfig config,
            Function<ProducerContext, MultiBackupReplicationManager> managerFactory)
            throws IOException {
        return startWithMultiBackup(config, managerFactory, null);
    }

    /**
     * Variant of {@link #startWithMultiBackup(OndeNodeServerConfig, Function)} that also wires the
     * etcd fencing-token self-check.
     */
    public static OndeNodeServer startWithMultiBackup(
            OndeNodeServerConfig config,
            Function<ProducerContext, MultiBackupReplicationManager> managerFactory,
            PrimarySelfCheck selfCheck)
            throws IOException {
        return start(
                config,
                null,
                null,
                Objects.requireNonNull(managerFactory, "managerFactory"),
                selfCheck);
    }

    private static OndeNodeServer start(
            OndeNodeServerConfig config,
            ReplicationStreamClient replication,
            Function<ProducerContext, GracePeriodManager> gpmFactory,
            Function<ProducerContext, MultiBackupReplicationManager> mbrmFactory,
            PrimarySelfCheck selfCheck)
            throws IOException {
        return start(config, replication, gpmFactory, mbrmFactory, selfCheck, null, null, null);
    }

    /**
     * Variant accepting an {@link ActiveSetManager} so an {@link ActiveSetMembershipCheck} can be
     * wired into the per-append path (prompt 02.08, Gap 1). The membership check is skipped if
     * {@code activeSetManager} is {@code null}.
     */
    public static OndeNodeServer startWithActiveSet(
            OndeNodeServerConfig config,
            Function<ProducerContext, MultiBackupReplicationManager> managerFactory,
            ActiveSetManager activeSetManager)
            throws IOException {
        return start(
                config,
                null,
                null,
                Objects.requireNonNull(managerFactory, "managerFactory"),
                null,
                Objects.requireNonNull(activeSetManager, "activeSetManager"),
                null,
                null);
    }

    /**
     * Migration-enabled variant (T15, prompt 04.05). Wires both halves of the migration protocol —
     * the source-side {@code Migrate} handler and the target-side {@code Transfer} handler — onto
     * the same gRPC server, plus the {@link MigrationRegistry} that the append path consults to
     * bounce writes during FREEZING. Pass {@code coord} so the orchestrator can take the etcd lock
     * + run the CAS that promotes the target.
     */
    public static OndeNodeServer startWithMigration(
            OndeNodeServerConfig config, CoordinationStore coord) throws IOException {
        return start(
                config,
                /* replication */ null,
                /* gpmFactory */ null,
                /* mbrmFactory */ null,
                /* selfCheck */ null,
                /* activeSetManager */ null,
                Objects.requireNonNull(coord, "coord"),
                /* tsaClientOverride */ null);
    }

    private static OndeNodeServer start(
            OndeNodeServerConfig config,
            ReplicationStreamClient replication,
            Function<ProducerContext, GracePeriodManager> gpmFactory,
            Function<ProducerContext, MultiBackupReplicationManager> mbrmFactory,
            PrimarySelfCheck selfCheck,
            ActiveSetManager activeSetManager,
            CoordinationStore migrationCoord,
            StoreTsaClient tsaClientOverride)
            throws IOException {
        Objects.requireNonNull(config, "config");

        // mTLS preflight (D46.8). When tlsEnabled=true we ensure the per-node X.509 cert exists
        // (or generate it), build the trust store from the persisted log, and assemble the
        // SslContext for the gRPC server. When tlsEnabled=false we proceed plaintext but warn so
        // production deployments don't accidentally launch unencrypted.
        io.grpc.netty.shaded.io.netty.handler.ssl.SslContext sslContext = null;
        // Client-side context for outbound intra-cluster gRPC channels (replication via MBRM,
        // migration via OndeMigrationServiceImpl). Built from the same MtlsHandshake as the
        // server-side context so both sides present the same node identity. LAUNCH.07 Gap 1.1
        // wired the migration path; replication path was LAUNCH.06 Item 1.
        io.grpc.netty.shaded.io.netty.handler.ssl.SslContext clientSslContext = null;
        io.onde.store.internal.crypto.NodeTrustStore trustStore = null;
        if (config.tlsEnabled()) {
            try {
                io.onde.store.crypto.TlsConfig tlsCfg = config.effectiveTlsConfig();
                io.onde.store.internal.crypto.NodeCertManager certManager =
                        io.onde.store.internal.crypto.NodeCertManager.loadOrCreate(
                                config.dataDir(),
                                config.nodeId(),
                                tlsCfg.clusterId(),
                                tlsCfg.certValidity());
                io.onde.store.internal.crypto.NodeIdentity identity =
                        io.onde.store.internal.crypto.NodeIdentity.fromKeyPair(config.keyPair());
                io.onde.store.internal.crypto.NodeTrustLog trustLog =
                        io.onde.store.internal.crypto.NodeTrustLog.open(
                                config.dataDir(), identity, new HybridLogicalClock());
                trustStore = io.onde.store.internal.crypto.NodeTrustStore.build(trustLog);
                io.onde.store.internal.crypto.MtlsHandshake handshake =
                        io.onde.store.internal.crypto.MtlsHandshake.create(
                                certManager, trustStore, tlsCfg, config.nodeId());
                sslContext = handshake.serverContext();
                clientSslContext = handshake.clientContext();
            } catch (java.io.IOException e) {
                throw new IOException(
                        "mTLS preflight failed for node "
                                + config.nodeId()
                                + " — check that "
                                + config.dataDir()
                                + "/keys/ is writable and any existing node.crt/node.key are valid"
                                + " PEM-encoded ECDSA P-256: "
                                + e.getMessage(),
                        e);
            }
        } else {
            System.err.printf(
                    "[mtls] tlsEnabled=false on node %s — gRPC traffic is plaintext. Production"
                            + " deployments should set tlsEnabled=true.%n",
                    config.nodeId());
        }

        // Operational guards (prompt 02.08) — created BEFORE the producer so the corruption
        // listener is wired through to every OndeSegment as it opens.
        NodeHealthState nodeHealth = new NodeHealthState();
        ProducerContext producer =
                ProducerContext.open(
                        config.dataDir(),
                        config.producerId(),
                        config.shardId(),
                        config.segmentSize(),
                        config.keyPair(),
                        ProducerContext.DEFAULT_FSYNC_MODE,
                        ProducerContext.DEFAULT_BATCH_SIZE,
                        nodeHealth.asCorruptionListener());
        // D43 / F-8: this node is the primary — install the SegmentRotation lifecycle-event
        // emitter so every rotation produces an in-chain signed event. Backups skip this; their
        // promote() path installs the emitter as part of the promotion sequence.
        producer.enableLifecycleEmission();

        HybridLogicalClock clock = new HybridLogicalClock();
        GracePeriodManager gracePeriod = null;
        if (gpmFactory != null) {
            try {
                gracePeriod = gpmFactory.apply(producer);
            } catch (RuntimeException e) {
                try {
                    producer.close();
                } catch (IOException closeFail) {
                    e.addSuppressed(closeFail);
                }
                throw e;
            }
        }
        MultiBackupReplicationManager multiBackup = null;
        if (mbrmFactory != null) {
            try {
                multiBackup = mbrmFactory.apply(producer);
            } catch (RuntimeException e) {
                if (gracePeriod != null) {
                    try {
                        gracePeriod.close();
                    } catch (RuntimeException ignored) {
                        // best-effort during a failure-cleanup path
                    }
                }
                try {
                    producer.close();
                } catch (IOException closeFail) {
                    e.addSuppressed(closeFail);
                }
                throw e;
            }
        }
        // Per-node read cache for closed segments — T19. Default 2 GiB. Open segments are
        // never cached; PullHandler reads them from the live mmap each time.
        ReadCache readCache =
                ReadCache.create(
                        producer.segments(), producer.cas(), config.producerId(), config.shardId());
        PullHandler pullHandler = new PullHandler(producer, readCache);

        // Startup audit (prompt 02.08b): walk up to STARTUP_AUDIT_MAX_EVENTS events and count
        // those without active-set metadata. Bounded scan so multi-million-event chains don't
        // make startup slow. The metric is the operator-visible signal; the warn log surfaces
        // the first missing hash for triage.
        MeterRegistry meterRegistry = new SimpleMeterRegistry();
        // JVM-level binders (LAUNCH.07 Gap 11.1). Every Java service is expected to expose
        // GC pause counts, heap usage, thread counts, classloader counts, and CPU/uptime
        // gauges. The binders are free (Micrometer-bundled, no extra deps); not binding them
        // forces operators to glue together JMX or write their own bindings.
        new io.micrometer.core.instrument.binder.jvm.JvmGcMetrics().bindTo(meterRegistry);
        new io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics().bindTo(meterRegistry);
        new io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics().bindTo(meterRegistry);
        new io.micrometer.core.instrument.binder.jvm.ClassLoaderMetrics().bindTo(meterRegistry);
        new io.micrometer.core.instrument.binder.system.ProcessorMetrics().bindTo(meterRegistry);
        new io.micrometer.core.instrument.binder.system.UptimeMetrics().bindTo(meterRegistry);
        BackupNodeServer.registerHlcMetrics(meterRegistry, clock, config.nodeId());
        int initialGapCount =
                producer.findEventsMissingActiveSetMetadata(
                                EventHash.GENESIS, STARTUP_AUDIT_MAX_EVENTS)
                        .size();

        // Disk-space guard (prompt 02.08, T3). Always-on operational guard. Polling cadence
        // 30s; the guard's enforceWritable() consults the cached status and never blocks the
        // hot path on a filesystem probe.
        ScheduledExecutorService healthScheduler =
                Executors.newSingleThreadScheduledExecutor(
                        r -> {
                            Thread t = new Thread(r, "onde-health-" + config.nodeId());
                            t.setDaemon(true);
                            return t;
                        });
        DiskSpaceGuard diskSpaceGuard =
                DiskSpaceGuard.create(
                                config.dataDir(),
                                DiskSpaceGuard.DEFAULT_CHECK_INTERVAL,
                                healthScheduler)
                        .start();

        // Active-set membership check (prompt 02.08, Gap 1) — wired only when an
        // ActiveSetManager has been provided. Otherwise membership is irrelevant for this
        // node (legacy two-node deployments, single-node tests).
        ActiveSetMembershipCheck membershipCheck =
                activeSetManager == null
                        ? null
                        : ActiveSetMembershipCheck.create(activeSetManager, config.nodeId());

        // Migration wiring (T15, prompt 04.05). When a CoordinationStore is provided the per-node
        // MigrationRegistry is created so the append path can consult its freeze flag, and the
        // OndeMigrationService is registered alongside the OndeNodeService on the same gRPC server.
        MigrationRegistry migrationRegistry =
                migrationCoord == null ? null : new MigrationRegistry();
        OndeNodeServiceImpl service =
                new OndeNodeServiceImpl(
                        producer,
                        clock,
                        replication,
                        gracePeriod,
                        multiBackup,
                        selfCheck,
                        membershipCheck,
                        diskSpaceGuard,
                        nodeHealth,
                        migrationRegistry == null ? null : migrationRegistry.freeze(),
                        OndeNodeServiceImpl.DEFAULT_REPLICATION_TIMEOUT,
                        pullHandler);

        // One virtual thread per request — scales to thousands of concurrent calls without a
        // platform-thread cap. Blocking inside a handler (e.g. on the producer write lock or
        // on disk fsync) merely unmounts the VT; it never starves the carrier pool.
        ExecutorService handlerExecutor = Executors.newVirtualThreadPerTaskExecutor();

        OndeMigrationServiceImpl migrationService = null;
        if (migrationCoord != null) {
            java.nio.file.Path stagingRoot = config.dataDir().resolve("migration-staging");
            java.nio.file.Files.createDirectories(stagingRoot);
            migrationService =
                    new OndeMigrationServiceImpl(
                            migrationCoord,
                            service,
                            producer,
                            migrationRegistry,
                            config.nodeId(),
                            config.shardId(),
                            stagingRoot,
                            clientSslContext);
        }

        // F-STORE-QUERY-1 wiring. The query service is only useful when the producer has an
        // attached IndexManager (the production write path records appends into the D45 index).
        // Servers without an attached index manager still expose the service but every RPC
        // returns FAILED_PRECONDITION until indexing is wired — surfaces the missing dependency
        // explicitly instead of returning silently-empty results.
        io.onde.store.internal.OndeQueryServiceImpl queryService =
                new io.onde.store.internal.OndeQueryServiceImpl(producer);

        Server grpcServer;
        try {
            NettyServerBuilder serverBuilder =
                    NettyServerBuilder.forPort(config.port())
                            .addService(service)
                            .addService(queryService)
                            .executor(handlerExecutor);
            if (sslContext != null) {
                serverBuilder.sslContext(sslContext);
            }
            if (migrationService != null) {
                serverBuilder.addService(migrationService);
            }
            grpcServer = serverBuilder.build().start();
        } catch (IOException | RuntimeException e) {
            handlerExecutor.shutdownNow();
            try {
                diskSpaceGuard.close();
            } catch (RuntimeException closeFail) {
                e.addSuppressed(closeFail);
            }
            healthScheduler.shutdownNow();
            if (multiBackup != null) {
                try {
                    multiBackup.close();
                } catch (RuntimeException closeFail) {
                    e.addSuppressed(closeFail);
                }
            }
            if (gracePeriod != null) {
                try {
                    gracePeriod.close();
                } catch (RuntimeException closeFail) {
                    e.addSuppressed(closeFail);
                }
            }
            try {
                producer.close();
            } catch (IOException closeFail) {
                e.addSuppressed(closeFail);
            }
            throw e;
        }
        // D50.7 / 09.07.1.2 — external time anchoring scheduler. Wired only when timeAnchoring is
        // enabled (which it is by default per OndeNodeServerConfig.defaultBundledTimeAnchoring()).
        // Tests inject a custom StoreTsaClient via startWithTsaClient(...) so the integration
        // surface can be exercised without real TSA HTTP calls; production deployments use the
        // bundled HttpStoreTsaClient.
        StoreTimeAnchoringConfig anchoringConfig = config.timeAnchoring();
        StoreTimeAnchorScheduler anchorScheduler = null;
        if (anchoringConfig.enabled()) {
            try {
                StoreChainHeadProvider headProvider =
                        new DefaultStoreChainHeadProvider(producer, clock);
                StoreAnchorEmitter anchorEmitter = new DefaultStoreAnchorEmitter(producer);
                StoreTsaClient tsa =
                        tsaClientOverride != null ? tsaClientOverride : new HttpStoreTsaClient();
                anchorScheduler =
                        new StoreTimeAnchorScheduler(
                                anchoringConfig, headProvider, tsa, anchorEmitter);
                anchorScheduler.start();
                // Operator-facing startup notice (D50.10) — surfaces the bundled-defaults case so
                // operators understand why outbound TSA traffic appears. Suppressed when the
                // operator wired a custom TSA list (treated as customer-configured).
                if (isBundledDefaults(anchoringConfig)) {
                    System.err.printf(
                            "[time-anchoring] Store node %s is anchoring producer chain '%s'"
                                    + " against the bundled FreeTSA + DigiCert TSA list every %s."
                                    + " Disable with .timeAnchoring(StoreTimeAnchoringConfig.disabled())"
                                    + " or configure a custom TSA list to suppress this notice.%n",
                            config.nodeId(), config.producerId(), anchoringConfig.cadence());
                }
            } catch (RuntimeException e) {
                // Anchor wiring must never block server startup — D50.3. If construction fails for
                // any reason (e.g. an internal validation surfacing), log loudly and proceed
                // without the scheduler so the data plane still comes up.
                System.err.printf(
                        "[time-anchoring] failed to start anchor scheduler on node %s: %s — node"
                                + " will start without external time anchoring.%n",
                        config.nodeId(), e.getMessage());
                anchorScheduler = null;
            }
        }
        OndeNodeServer server =
                new OndeNodeServer(
                        config,
                        producer,
                        clock,
                        gracePeriod,
                        multiBackup,
                        readCache,
                        nodeHealth,
                        diskSpaceGuard,
                        healthScheduler,
                        meterRegistry,
                        initialGapCount,
                        handlerExecutor,
                        grpcServer,
                        anchorScheduler);
        // Register the startup-audit gauge AFTER server construction so the gauge reads the
        // server's volatile field (rather than capturing a constant). If the audit later
        // becomes periodic this same field can be refreshed.
        Gauge.builder(
                        "onde.metadata.active_set.gap_count",
                        server,
                        s -> (double) s.activeSetMetadataGapCount)
                .description(
                        "Events scanned at startup that lack active-set metadata. Non-zero"
                                + " indicates a provenance gap — verifier will flag those events.")
                .tag("node_id", config.nodeId())
                .register(meterRegistry);
        if (initialGapCount > 0) {
            System.err.printf(
                    "[startup-audit] %d of last %d events have no active-set metadata. These"
                            + " events are durable but their provenance cannot be reconstructed"
                            + " for proof generation.%n",
                    initialGapCount, STARTUP_AUDIT_MAX_EVENTS);
        }
        return server;
    }

    /**
     * True when the configured anchoring matches the bundled-defaults shape: enabled, exactly the
     * two bundled endpoints in the canonical order, with the bundled-default cadence + redundancy.
     * Used to gate the operator-facing startup notice — customer-configured TSAs suppress it
     * because the operator already knows what they wired.
     */
    private static boolean isBundledDefaults(StoreTimeAnchoringConfig cfg) {
        if (!cfg.enabled()) {
            return false;
        }
        if (!cfg.cadence().equals(OndeNodeServerConfig.DEFAULT_BUNDLED_ANCHOR_CADENCE)) {
            return false;
        }
        if (cfg.redundancy() != 1) {
            return false;
        }
        if (cfg.tsaEndpoints().size() != 2) {
            return false;
        }
        return cfg.tsaEndpoints().get(0).equals(OndeNodeServerConfig.BUNDLED_FREETSA)
                && cfg.tsaEndpoints().get(1).equals(OndeNodeServerConfig.BUNDLED_DIGICERT);
    }

    /**
     * Read-only status view of the multi-backup replication manager wired into this server, or
     * {@code null}.
     *
     * <p>The implementation type is internal — callers see only the {@link
     * io.onde.store.replication.MultiBackupStatus} contract.
     */
    public io.onde.store.replication.MultiBackupStatus multiBackup() {
        return multiBackup;
    }

    /** The grace-period manager wired into this server, or {@code null}. */
    public GracePeriodManager gracePeriod() {
        return gracePeriod;
    }

    /** The read cache backing this server's pull handler. */
    public ReadCache readCache() {
        return readCache;
    }

    /** Node-health state — exposed so callers can wire metrics or react to demotion. */
    public NodeHealthState nodeHealth() {
        return nodeHealth;
    }

    /** Disk-space guard polling the data directory. */
    public DiskSpaceGuard diskSpaceGuard() {
        return diskSpaceGuard;
    }

    /**
     * The external time-anchor scheduler wired into this server, or {@code null} if anchoring is
     * disabled in {@link OndeNodeServerConfig#timeAnchoring()}. Tests use this to drive a
     * synchronous {@code tick()} against a mock TSA without waiting for the real cadence.
     */
    public StoreTimeAnchorScheduler timeAnchorScheduler() {
        return timeAnchorScheduler;
    }

    /**
     * Server-owned MeterRegistry — exposes the startup-audit gauge and disk-guard gauges to tests
     * and operators. Created with a fresh {@link SimpleMeterRegistry} per server.
     */
    public MeterRegistry meterRegistry() {
        return meterRegistry;
    }

    /** Most recent startup-audit gap count. */
    public int activeSetMetadataGapCount() {
        return activeSetMetadataGapCount;
    }

    /** Bound port, useful when {@code port=0} was passed (auto-assign during tests). */
    public int port() {
        return grpcServer.getPort();
    }

    public OndeNodeServerConfig config() {
        return config;
    }

    public ProducerContext producer() {
        return producer;
    }

    public HybridLogicalClock clock() {
        return clock;
    }

    /** Block the caller until the server stops accepting requests. */
    public void awaitTermination() throws InterruptedException {
        grpcServer.awaitTermination();
    }

    /**
     * Stop accepting new requests, drain in-flight handlers (up to {@code timeout}), then flush +
     * close the producer and release the handler executor. After this returns the server cannot be
     * restarted — open a fresh instance instead.
     */
    public synchronized void shutdownGracefully(Duration timeout)
            throws InterruptedException, IOException {
        if (closed) {
            return;
        }
        closed = true;
        Objects.requireNonNull(timeout, "timeout");

        IOException firstFailure = null;

        // Refuse new requests and let in-flight handlers finish.
        grpcServer.shutdown();
        boolean drained = grpcServer.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS);
        if (!drained) {
            grpcServer.shutdownNow();
            grpcServer.awaitTermination(1, TimeUnit.SECONDS);
        }

        // Stop the handler executor. Virtual threads exit when their task ends — shutdown()
        // waits for in-flight tasks; the gRPC server above already stopped feeding new ones.
        handlerExecutor.shutdown();
        if (!handlerExecutor.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
            handlerExecutor.shutdownNow();
        }

        // Stop the time-anchor scheduler — its single daemon thread is owned by us. Stopped
        // BEFORE the producer so any in-flight tick that has already requested a TSA token
        // completes its writeLifecycleEvent (or fails into the swallow-and-log path) against a
        // live producer.
        if (timeAnchorScheduler != null) {
            try {
                timeAnchorScheduler.close();
            } catch (RuntimeException e) {
                if (firstFailure == null) {
                    firstFailure = new IOException("StoreTimeAnchorScheduler close failed", e);
                }
            }
        }

        // Stop the disk-space guard's polling — its scheduler is owned by us.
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

        // Stop the multi-backup manager (if wired) BEFORE the producer — same rationale as
        // the single-backup grace period manager: in-flight per-backup recovery should see a
        // stable producer state.
        if (multiBackup != null) {
            try {
                multiBackup.close();
            } catch (RuntimeException e) {
                if (firstFailure == null) {
                    firstFailure = new IOException("MultiBackupReplicationManager close failed", e);
                }
            }
        }
        // Stop the grace-period manager BEFORE closing the producer, so any in-flight
        // recovery sees a stable producer state.
        if (gracePeriod != null) {
            try {
                gracePeriod.close();
            } catch (RuntimeException e) {
                if (firstFailure == null) {
                    firstFailure = new IOException("GracePeriodManager close failed", e);
                }
            }
        }
        // Drop the read cache BEFORE the producer — its loader holds the SegmentManager.
        if (readCache != null) {
            try {
                readCache.close();
            } catch (RuntimeException e) {
                if (firstFailure == null) {
                    firstFailure = new IOException("ReadCache close failed", e);
                }
            }
        }
        // Flush + close the producer last so any work the handlers committed is durable
        // before we let the JVM exit.
        try {
            producer.close();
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
