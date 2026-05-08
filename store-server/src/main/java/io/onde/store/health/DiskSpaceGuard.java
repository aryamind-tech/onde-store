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
package io.onde.store.health;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Guards the data directory against disk-full conditions (T3 fault model). Polls the underlying
 * {@link FileStore} on a fixed cadence (default 30s) and exposes a fast in-memory status to the
 * append path via {@link #enforceWritable()} — synchronous fs probes on every write would blow the
 * latency budget.
 *
 * <h2>Thresholds</h2>
 *
 * <ul>
 *   <li>{@link #WARNING_THRESHOLD} — 90% used. Status flips to {@link Status#WARNING}; logged once
 *       per transition. Writes still allowed.
 *   <li>{@link #HARD_LIMIT} — 99% used. Status flips to {@link Status#BLOCKED}; logged once. {@link
 *       #enforceWritable()} starts throwing {@link DiskFullException}.
 * </ul>
 *
 * <h2>Test seam</h2>
 *
 * <p>Production wiring uses {@link #create(Path, Duration, ScheduledExecutorService)} which reads
 * the real filesystem. Tests inject a {@link Supplier Supplier&lt;DiskUsage&gt;} via {@link
 * #createWithUsageSource(Supplier, Duration, ScheduledExecutorService)} so the guard's decisions
 * can be driven deterministically.
 */
public final class DiskSpaceGuard implements AutoCloseable {

    /** Soft warning at 90% used — operators should provision more space. */
    public static final double WARNING_THRESHOLD = 0.90;

    /** Hard limit at 99% used — writes refused to prevent corrupt-on-flush. */
    public static final double HARD_LIMIT = 0.99;

    /** Default polling cadence — 30s is faster than disks fill in practice. */
    public static final Duration DEFAULT_CHECK_INTERVAL = Duration.ofSeconds(30);

    /** Discrete status levels. Strictly ordered: OK < WARNING < BLOCKED. */
    public enum Status {
        OK,
        WARNING,
        BLOCKED
    }

    /** Snapshot of disk usage at a point in time. */
    public record DiskUsage(long totalBytes, long usedBytes) {

        public DiskUsage {
            if (totalBytes < 0 || usedBytes < 0 || usedBytes > totalBytes) {
                throw new IllegalArgumentException(
                        "invalid DiskUsage: total=" + totalBytes + " used=" + usedBytes);
            }
        }

        public long freeBytes() {
            return totalBytes - usedBytes;
        }

        public double ratio() {
            return totalBytes == 0 ? 0.0 : (double) usedBytes / totalBytes;
        }
    }

    private final Supplier<DiskUsage> usageSource;
    private final ScheduledExecutorService scheduler;
    private final Duration checkInterval;
    private final AtomicReference<Status> currentStatus = new AtomicReference<>(Status.OK);
    private final AtomicReference<DiskUsage> currentUsage = new AtomicReference<>(zeroUsage());
    private final boolean ownsScheduler;
    private ScheduledFuture<?> task;
    private volatile boolean closed;

    private DiskSpaceGuard(
            Supplier<DiskUsage> usageSource,
            ScheduledExecutorService scheduler,
            Duration checkInterval,
            boolean ownsScheduler) {
        this.usageSource = usageSource;
        this.scheduler = scheduler;
        this.checkInterval = checkInterval;
        this.ownsScheduler = ownsScheduler;
    }

    /**
     * Production factory — backs the usage source with a {@link FileStore} probe of {@code
     * dataDir}. The supplied scheduler is used for the periodic check; the guard does not own it.
     */
    public static DiskSpaceGuard create(
            Path dataDir, Duration checkInterval, ScheduledExecutorService scheduler) {
        Objects.requireNonNull(dataDir, "dataDir");
        io.onde.store.internal.ConfigValidation.requirePositive(checkInterval, "checkInterval");
        Objects.requireNonNull(scheduler, "scheduler");
        Supplier<DiskUsage> source =
                () -> {
                    try {
                        FileStore store = Files.getFileStore(dataDir);
                        long total = store.getTotalSpace();
                        long usable = store.getUsableSpace();
                        // Linux's getUsableSpace can briefly exceed getTotalSpace under TMPFS
                        // accounting quirks; clamp for sanity.
                        long used = Math.max(0L, total - Math.min(usable, total));
                        return new DiskUsage(total, used);
                    } catch (IOException e) {
                        throw new UncheckedIOException(
                                "failed to probe FileStore for " + dataDir, e);
                    }
                };
        return createWithUsageSource(source, checkInterval, scheduler);
    }

    /** Test seam — accept an injected usage source. */
    public static DiskSpaceGuard createWithUsageSource(
            Supplier<DiskUsage> usageSource,
            Duration checkInterval,
            ScheduledExecutorService scheduler) {
        Objects.requireNonNull(usageSource, "usageSource");
        io.onde.store.internal.ConfigValidation.requirePositive(checkInterval, "checkInterval");
        Objects.requireNonNull(scheduler, "scheduler");
        return new DiskSpaceGuard(usageSource, scheduler, checkInterval, false);
    }

    /** Start the periodic check; idempotent. */
    public DiskSpaceGuard start() {
        if (closed) {
            throw new IllegalStateException("DiskSpaceGuard is closed");
        }
        if (task != null) {
            return this;
        }
        // Run an initial probe synchronously so the first writer sees the real status, not
        // the OK default.
        check();
        task =
                scheduler.scheduleAtFixedRate(
                        this::check,
                        checkInterval.toMillis(),
                        checkInterval.toMillis(),
                        TimeUnit.MILLISECONDS);
        return this;
    }

    /** Synchronous check — also called by the scheduler. Updates {@link #status()}. */
    public void check() {
        if (closed) {
            return;
        }
        DiskUsage usage;
        try {
            usage = usageSource.get();
        } catch (RuntimeException e) {
            // Probe failure (e.g. directory removed). Treat as OK rather than escalating —
            // the operator already has bigger problems if the data dir is gone.
            return;
        }
        currentUsage.set(usage);
        Status next = statusFor(usage.ratio());
        Status prev = currentStatus.getAndSet(next);
        if (prev != next) {
            logTransition(prev, next, usage);
        }
    }

    private static Status statusFor(double ratio) {
        if (ratio >= HARD_LIMIT) {
            return Status.BLOCKED;
        }
        if (ratio >= WARNING_THRESHOLD) {
            return Status.WARNING;
        }
        return Status.OK;
    }

    private void logTransition(Status prev, Status next, DiskUsage usage) {
        // We avoid pulling SLF4J transitively into the data plane just for a status log;
        // emit to System.err so operators see the transition in journalctl/stderr capture.
        // Production deployments wire the metric (registerMetrics) for alerting anyway.
        String marker =
                switch (next) {
                    case OK -> "[disk-guard] OK";
                    case WARNING -> "[disk-guard] WARNING";
                    case BLOCKED -> "[disk-guard] BLOCKED";
                };
        System.err.printf(
                "%s: usage=%.4f total=%d used=%d free=%d (transition %s → %s)%n",
                marker,
                usage.ratio(),
                usage.totalBytes(),
                usage.usedBytes(),
                usage.freeBytes(),
                prev,
                next);
    }

    /** Refuse the write if we are at or above the hard limit. */
    public void enforceWritable() throws DiskFullException {
        Status status = currentStatus.get();
        if (status == Status.BLOCKED) {
            DiskUsage usage = currentUsage.get();
            throw new DiskFullException(
                    String.format(
                            "DISK_FULL: usage at %.2f%% — above %.0f%% hard limit. Free %d bytes."
                                    + " Free disk space or provision additional storage. Writes"
                                    + " refused to prevent corruption.",
                            usage.ratio() * 100.0, HARD_LIMIT * 100.0, usage.freeBytes()));
        }
    }

    /** Latest observed status. */
    public Status status() {
        return currentStatus.get();
    }

    /** Latest observed disk usage. */
    public DiskUsage currentUsage() {
        return currentUsage.get();
    }

    public double currentRatio() {
        return currentUsage.get().ratio();
    }

    /**
     * Bind {@code onde.disk.usage_ratio}, {@code onde.disk.status}, {@code onde.disk.free_bytes}.
     */
    public void registerMetrics(MeterRegistry registry, String nodeId) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(nodeId, "nodeId");
        Tags tags = Tags.of("node_id", nodeId);
        Gauge.builder("onde.disk.usage_ratio", this, DiskSpaceGuard::currentRatio)
                .description("Data-directory disk usage ratio (0.0 = empty, 1.0 = full).")
                .tags(tags)
                .register(registry);
        Gauge.builder("onde.disk.status", this, g -> statusToDouble(g.status()))
                .description("Disk status: 0=OK, 1=WARNING, 2=BLOCKED.")
                .tags(tags)
                .register(registry);
        Gauge.builder("onde.disk.free_bytes", this, g -> (double) g.currentUsage().freeBytes())
                .description("Free bytes available on the data-directory FileStore.")
                .tags(tags)
                .register(registry);
    }

    private static double statusToDouble(Status status) {
        return switch (status) {
            case OK -> 0.0;
            case WARNING -> 1.0;
            case BLOCKED -> 2.0;
        };
    }

    @Override
    public void close() {
        closed = true;
        if (task != null) {
            task.cancel(false);
        }
        if (ownsScheduler) {
            scheduler.shutdownNow();
        }
    }

    private static DiskUsage zeroUsage() {
        return new DiskUsage(0L, 0L);
    }
}
