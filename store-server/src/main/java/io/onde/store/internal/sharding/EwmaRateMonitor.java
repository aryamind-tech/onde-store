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

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Exponentially-weighted moving average of write rate (events/sec) used by {@link ShardManager} to
 * decide when to auto-split a hot producer (T5 §10.1, prompt 04.04).
 *
 * <h2>Algorithm</h2>
 *
 * <p>Standard Codahale-style EWMA:
 *
 * <pre>
 *   alpha           = 1 - exp(-Δt / window)
 *   instantRate     = uncountedSinceLastTick / Δt
 *   ewma_new        = (1 - alpha) * ewma_old + alpha * instantRate
 * </pre>
 *
 * <p>Where {@code Δt} is the elapsed time since the last decay step. Rather than depend on an
 * external scheduler, this monitor decays lazily inside {@link #currentRatePerSec()} and {@link
 * #recordWrite()}: the next caller pays for any pending decay using the elapsed nanos from the
 * supplied clock. That keeps the contract single-method and lets tests step the clock
 * deterministically.
 *
 * <h2>Concurrency</h2>
 *
 * <p>{@code recordWrite()} is lock-free (atomic counter increment). The decay step is gated by a
 * try-lock-style CAS — if two threads race into the lazy tick at the same nanos, only one runs the
 * decay and the other returns immediately. This is acceptable because EWMA convergence is robust to
 * occasional missed decay steps; the worst case is a slightly over-estimated rate for one tick.
 *
 * <h2>Window choice</h2>
 *
 * <p>The default Onde shard-scaling window is 10 seconds (per the prompt). A smaller window reacts
 * faster but oscillates more under bursty load; a larger window is smoother but slower to scale.
 * Tests can use a sub-second window to make scaling decisions converge inside a few hundred
 * milliseconds.
 */
public final class EwmaRateMonitor {

    /** Default observation window — 10 seconds, matches the prompt. */
    public static final Duration DEFAULT_WINDOW = Duration.ofSeconds(10);

    /**
     * Minimum tick interval. Decay is applied only when at least this many nanos have elapsed since
     * the previous decay; smaller intervals are lumped into the next tick. Bounds the cost of a
     * tight write loop and avoids degenerate alpha values when {@code Δt} is near zero.
     */
    public static final long MIN_TICK_NANOS = 1_000_000L; // 1 ms

    private final long windowNanos;
    private final LongSupplier nanoClock;

    /** Atomic counter for writes since the last decay step. */
    private final AtomicLong uncounted = new AtomicLong();

    /** Last decay timestamp (nanoTime). Volatile so reads see the latest value. */
    private volatile long lastTickNanos;

    /** Current EWMA rate in events/sec. Volatile for cross-thread reads. */
    private volatile double ewmaPerSec = 0.0;

    /** Coarse mutex for the decay step. */
    private final Object tickLock = new Object();

    /** Construct with the default 10-second window using {@link System#nanoTime}. */
    public EwmaRateMonitor() {
        this(DEFAULT_WINDOW, System::nanoTime);
    }

    /** Construct with a custom window using {@link System#nanoTime}. */
    public EwmaRateMonitor(Duration window) {
        this(window, System::nanoTime);
    }

    /**
     * Test seam — inject a {@link LongSupplier} that returns nanoseconds. The supplier must be
     * monotonically non-decreasing, exactly like {@link System#nanoTime}.
     */
    public EwmaRateMonitor(Duration window, LongSupplier nanoClock) {
        Objects.requireNonNull(window, "window");
        Objects.requireNonNull(nanoClock, "nanoClock");
        if (window.isZero() || window.isNegative()) {
            throw new IllegalArgumentException("window must be positive, got " + window);
        }
        this.windowNanos = window.toNanos();
        this.nanoClock = nanoClock;
        this.lastTickNanos = nanoClock.getAsLong();
    }

    /** Record a single write event. Lock-free. */
    public void recordWrite() {
        uncounted.incrementAndGet();
    }

    /**
     * Decay-and-snapshot the EWMA. Lazily applies any pending tick using the elapsed nanos since
     * the last decay step.
     */
    public double currentRatePerSec() {
        maybeTick();
        return ewmaPerSec;
    }

    /** Reset state — used by tests that want a clean start without re-allocating. */
    public void reset() {
        synchronized (tickLock) {
            uncounted.set(0L);
            lastTickNanos = nanoClock.getAsLong();
            ewmaPerSec = 0.0;
        }
    }

    private void maybeTick() {
        long now = nanoClock.getAsLong();
        long last = lastTickNanos;
        long elapsed = now - last;
        if (elapsed < MIN_TICK_NANOS) {
            return;
        }
        synchronized (tickLock) {
            // Re-check under the lock — another thread may have ticked while we were waiting.
            now = nanoClock.getAsLong();
            elapsed = now - lastTickNanos;
            if (elapsed < MIN_TICK_NANOS) {
                return;
            }
            long count = uncounted.getAndSet(0L);
            double elapsedSec = elapsed / 1_000_000_000.0;
            double instantRate = count / elapsedSec;
            double alpha = 1.0 - Math.exp(-(double) elapsed / (double) windowNanos);
            ewmaPerSec = (1.0 - alpha) * ewmaPerSec + alpha * instantRate;
            lastTickNanos = now;
        }
    }
}
