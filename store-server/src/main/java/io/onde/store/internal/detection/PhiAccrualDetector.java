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
package io.onde.store.internal.detection;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Phi Accrual failure detector (Hayashibara et al., 2004) for the primary↔backup heartbeat channel
 * — see T6 §10.1 ("Failure detection between primary and backup uses Phi Accrual on direct
 * heartbeats — not etcd lease expiry").
 *
 * <p>Maintains a sliding window of the last {@code windowSize} inter-arrival intervals between
 * heartbeats and computes a continuous suspicion value {@code phi}: roughly {@code -log10(P(missed
 * heartbeat is silently lost))}. Higher phi means more confidence that the peer has died. The
 * recommended threshold is around 8.0 — matches the Akka/Cassandra convention.
 *
 * <h2>Algorithm</h2>
 *
 * <p>For a current time gap {@code t} since the last heartbeat, given the historical mean {@code
 * mu} and standard deviation {@code sigma} of inter-arrival intervals:
 *
 * <pre>
 *   y     = (t - mu) / sigma
 *   e     = exp(-y * (1.5976 + 0.070566 * y * y))     // sigmoid-like CDF approximation
 *   p     = (t > mu) ? e / (1 + e) : 1 - 1 / (1 + e)
 *   phi   = -log10(p)
 * </pre>
 *
 * <p>This is the standard logistic approximation to the Normal CDF that Akka and Cassandra also
 * use. It is much faster than {@code java.util.Random}'s {@code nextGaussian} based lookup and
 * accurate to within 0.001 over the relevant range.
 *
 * <h2>Stability under low variance</h2>
 *
 * <p>When the network is very stable, {@code sigma} can collapse to almost zero, which makes even a
 * single-millisecond gap look like an enormous phi. {@link #PhiAccrualDetector(int, Duration)}
 * accepts a {@code minStdDev} floor — recommended ~50ms for a 100ms heartbeat interval. This is the
 * same guard Akka's PhiAccrualFailureDetector uses.
 *
 * <h2>Thread-safety</h2>
 *
 * <p>{@link #recordHeartbeat()}, {@link #phi()}, and {@link #isLikelyFailed(double)} are safe to
 * call from any thread. Internal state is guarded by the implicit monitor.
 */
public final class PhiAccrualDetector {

    /** Default sliding-window size — Hayashibara recommends 100. */
    public static final int DEFAULT_WINDOW_SIZE = 100;

    /** Default suspicion threshold — Akka/Cassandra convention. */
    public static final double DEFAULT_THRESHOLD = 8.0;

    /** Default minimum standard-deviation floor (50ms). */
    public static final Duration DEFAULT_MIN_STD_DEV = Duration.ofMillis(50);

    private final int windowSize;
    private final long minStdDevNanos;
    private final long[] intervals;
    private final TimeSource clock;
    private final AtomicLong lastHeartbeatNanos = new AtomicLong(-1L);

    private int count;
    private int writeIdx;

    /** Real-clock detector with the recommended defaults. */
    public PhiAccrualDetector() {
        this(DEFAULT_WINDOW_SIZE, DEFAULT_MIN_STD_DEV);
    }

    public PhiAccrualDetector(int windowSize, Duration minStdDev) {
        this(windowSize, minStdDev, System::nanoTime);
    }

    /**
     * Inject a deterministic clock — used by tests to drive phi up without real-time waits.
     * Production code should call {@link #PhiAccrualDetector(int, Duration)} which wires {@link
     * System#nanoTime}.
     */
    public PhiAccrualDetector(int windowSize, Duration minStdDev, TimeSource clock) {
        if (windowSize < 2) {
            throw new IllegalArgumentException("windowSize must be ≥ 2, got " + windowSize);
        }
        if (minStdDev.isNegative() || minStdDev.isZero()) {
            throw new IllegalArgumentException("minStdDev must be positive, got " + minStdDev);
        }
        this.windowSize = windowSize;
        this.minStdDevNanos = minStdDev.toNanos();
        this.intervals = new long[windowSize];
        this.clock = clock;
    }

    /**
     * Record that a heartbeat just landed. Call from the receiver's I/O path each time a remote
     * peer's heartbeat is acknowledged.
     */
    public synchronized void recordHeartbeat() {
        long now = clock.nanos();
        long previous = lastHeartbeatNanos.getAndSet(now);
        if (previous != -1L) {
            long interval = now - previous;
            intervals[writeIdx] = interval;
            writeIdx = (writeIdx + 1) % windowSize;
            if (count < windowSize) {
                count++;
            }
        }
    }

    /**
     * Current suspicion value. {@code 0.0} means "definitely alive"; large values mean "definitely
     * dead". Returns {@code 0.0} until at least 2 heartbeats have been recorded (insufficient data
     * to compute mean/stddev).
     */
    public synchronized double phi() {
        long lastBeat = lastHeartbeatNanos.get();
        if (count < 2 || lastBeat == -1L) {
            return 0.0;
        }
        long now = clock.nanos();
        long gapNanos = now - lastBeat;
        if (gapNanos <= 0) {
            return 0.0;
        }

        // Welford-style would be more numerically stable but for a 100-element window the
        // straightforward two-pass mean/variance is fine and avoids carrying extra state.
        long sum = 0L;
        for (int i = 0; i < count; i++) {
            sum += intervals[i];
        }
        double mean = (double) sum / (double) count;
        double sumSq = 0.0;
        for (int i = 0; i < count; i++) {
            double diff = intervals[i] - mean;
            sumSq += diff * diff;
        }
        double stdDev = Math.max(Math.sqrt(sumSq / count), (double) minStdDevNanos);

        double y = (gapNanos - mean) / stdDev;
        double e = Math.exp(-y * (1.5976 + 0.070566 * y * y));
        double p;
        if (gapNanos > mean) {
            p = e / (1.0 + e);
        } else {
            p = 1.0 - 1.0 / (1.0 + e);
        }
        // Guard log10(0) when p underflows.
        if (p <= 0.0) {
            return Double.MAX_VALUE;
        }
        return -Math.log10(p);
    }

    /** {@code phi() > threshold}. */
    public boolean isLikelyFailed(double threshold) {
        return phi() > threshold;
    }

    /** {@code phi() > DEFAULT_THRESHOLD}. */
    public boolean isLikelyFailed() {
        return isLikelyFailed(DEFAULT_THRESHOLD);
    }

    /** Time since the last recorded heartbeat. Returns {@link Duration#ZERO} if none. */
    public Duration timeSinceLastHeartbeat() {
        long lastBeat = lastHeartbeatNanos.get();
        if (lastBeat == -1L) {
            return Duration.ZERO;
        }
        return Duration.ofNanos(clock.nanos() - lastBeat);
    }

    /** Number of intervals currently in the window. */
    public synchronized int sampleCount() {
        return count;
    }

    /** Pluggable time source so unit tests can advance time deterministically. */
    @FunctionalInterface
    public interface TimeSource {
        long nanos();

        static TimeSource fixed(long nanos) {
            return () -> nanos;
        }

        static TimeSource fromMillisCounter(java.util.concurrent.atomic.AtomicLong millis) {
            return () -> TimeUnit.MILLISECONDS.toNanos(millis.get());
        }
    }
}
