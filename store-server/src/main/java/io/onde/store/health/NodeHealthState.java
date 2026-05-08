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
import io.onde.store.segment.CorruptionListener;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Process-wide node health (T3 fault model — segment corruption, unrecoverable failure). The mode
 * is one-way:
 *
 * <pre>
 *   OPERATIONAL  ── corruption detected ──&gt;  READ_ONLY  ── unrecoverable ──&gt;  FAILED
 * </pre>
 *
 * <p>A node never returns from {@link Mode#READ_ONLY} to {@link Mode#OPERATIONAL} without a process
 * restart and operator inspection — that's the spec's anti-pattern guard against silently
 * re-enabling writes on a broken disk.
 *
 * <h2>Reads in READ_ONLY</h2>
 *
 * <p>Pulls remain allowed in {@code READ_ONLY} mode so consumers can drain the chain and checkpoint
 * over to a healthy replica. Only writes are refused.
 *
 * <h2>Wiring</h2>
 *
 * <ul>
 *   <li>{@link io.onde.store.segment.OndeSegment} fires {@link #onCorruption} via the {@link
 *       CorruptionListener} adapter ({@link #asCorruptionListener()}).
 *   <li>{@link io.onde.store.internal.OndeNodeServiceImpl#append} calls {@link #enforceWritable()} on every
 *       write.
 *   <li>{@link io.onde.store.internal.detection.HeartbeatService} reads {@link #current()} and includes it
 *       in outbound heartbeats so peers see the demotion.
 * </ul>
 */
public final class NodeHealthState {

    /** Three possible modes. Strictly ordered: OPERATIONAL &lt; READ_ONLY &lt; FAILED. */
    public enum Mode {
        OPERATIONAL,
        READ_ONLY,
        FAILED
    }

    private final AtomicReference<Mode> mode = new AtomicReference<>(Mode.OPERATIONAL);
    private final AtomicReference<String> reason = new AtomicReference<>("");
    private final CopyOnWriteArrayList<Consumer<Mode>> listeners = new CopyOnWriteArrayList<>();

    public NodeHealthState() {}

    /** Current mode. */
    public Mode current() {
        return mode.get();
    }

    /** Most recent transition reason (empty while OPERATIONAL). */
    public String reason() {
        return reason.get();
    }

    /**
     * Transition into {@link Mode#READ_ONLY}. Idempotent: a second call has no effect. Will not
     * downgrade from {@link Mode#FAILED} (FAILED is terminal).
     */
    public void enterReadOnly(String reason, Throwable cause) {
        Objects.requireNonNull(reason, "reason");
        if (mode.compareAndSet(Mode.OPERATIONAL, Mode.READ_ONLY)) {
            this.reason.set(reason);
            log(Mode.READ_ONLY, reason, cause);
            notifyListeners(Mode.READ_ONLY);
        }
    }

    /**
     * Transition into {@link Mode#FAILED}. Allowed from any prior mode (terminal sink). The
     * listener fires only on the first transition into FAILED.
     */
    public void enterFailed(String reason, Throwable cause) {
        Objects.requireNonNull(reason, "reason");
        Mode previous = mode.getAndSet(Mode.FAILED);
        this.reason.set(reason);
        if (previous != Mode.FAILED) {
            log(Mode.FAILED, reason, cause);
            notifyListeners(Mode.FAILED);
        }
    }

    /** Per-write guard called by the append path. */
    public void enforceWritable() throws NodeNotWritableException {
        Mode m = mode.get();
        if (m == Mode.OPERATIONAL) {
            return;
        }
        throw new NodeNotWritableException(
                "NODE_NOT_WRITABLE: node is in "
                        + m
                        + " mode (reason: "
                        + reason.get()
                        + "). Writes refused. Inspect node logs for the underlying fault;"
                        + " process restart required to recover. Reads continue.");
    }

    /** Listener fires on each transition into a new mode. Idempotent registration. */
    public void onModeChange(Consumer<Mode> listener) {
        listeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /** Adapter so the onde-core {@link CorruptionListener} contract can drive READ_ONLY. */
    public CorruptionListener asCorruptionListener() {
        return this::enterReadOnly;
    }

    /** Bind {@code onde.node.health_mode} (0=OPERATIONAL, 1=READ_ONLY, 2=FAILED). */
    public void registerMetrics(MeterRegistry registry, String nodeId) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(nodeId, "nodeId");
        Tags tags = Tags.of("node_id", nodeId);
        Gauge.builder("onde.node.health_mode", this, h -> modeToDouble(h.current()))
                .description("Node health mode: 0=OPERATIONAL, 1=READ_ONLY, 2=FAILED.")
                .tags(tags)
                .register(registry);
    }

    private static double modeToDouble(Mode mode) {
        return switch (mode) {
            case OPERATIONAL -> 0.0;
            case READ_ONLY -> 1.0;
            case FAILED -> 2.0;
        };
    }

    private static void log(Mode mode, String reason, Throwable cause) {
        // Same rationale as DiskSpaceGuard — emit to stderr so operators see this in
        // journalctl / log capture even before SLF4J is wired.
        System.err.printf(
                "[node-health] entering %s: %s%s%n",
                mode, reason, cause == null ? "" : " (" + cause.getClass().getSimpleName() + ")");
    }

    private void notifyListeners(Mode mode) {
        for (Consumer<Mode> l : listeners) {
            try {
                l.accept(mode);
            } catch (RuntimeException ignored) {
                // best-effort
            }
        }
    }
}
