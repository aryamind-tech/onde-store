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
package io.onde.store.internal.segment;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Objects;

/**
 * Decides when the active segment should rotate. Per D43.1 (in {@code
 * onde/docs/SPEC_DECISIONS.md}), two triggers fire whichever first:
 *
 * <ul>
 *   <li><b>Time-based:</b> at the configured UTC hour-of-day (default 00:00). Each calendar day's
 *       window fires exactly once, the first time the active segment is checked at or after the
 *       configured hour. Segments that have already rotated for "today" (i.e. {@code lastRotatedAt}
 *       is on or after today's rotation moment) do NOT re-rotate.
 *   <li><b>Size-based:</b> when the active segment's size in bytes exceeds the configured {@code
 *       segmentMaxBytes}. Default 128 MiB.
 * </ul>
 *
 * <p>This class is pure decision logic — it does not own the segment state, does not perform the
 * rotation. The caller (typically {@link SegmentManager}) checks {@link #shouldRotate} on each
 * append and acts on the returned trigger.
 *
 * <p>Thread-safety: this class is immutable; all methods are pure functions of the current segment
 * state passed in. Callers that share a single instance across threads do not need additional
 * synchronization.
 */
public final class SegmentRotationManager {

    private final int rotationUtcHour;
    private final long segmentMaxBytes;
    private final Clock clock;

    /**
     * Reasons rotation can fire. Mirrors the {@code RotationTrigger} proto enum in onde-protocol's
     * {@code SegmentRotation} message.
     */
    public enum Trigger {
        /** No rotation needed. Caller continues appending to the active segment. */
        NONE,
        /** Configured UTC hour reached and not yet rotated today. */
        TIME_BASED,
        /** Active segment exceeded {@code segmentMaxBytes}. */
        SIZE_BASED,
    }

    public SegmentRotationManager(int rotationUtcHour, long segmentMaxBytes) {
        this(rotationUtcHour, segmentMaxBytes, Clock.systemUTC());
    }

    /**
     * Test constructor — accepts an arbitrary {@link Clock} for deterministic time-based testing.
     */
    public SegmentRotationManager(int rotationUtcHour, long segmentMaxBytes, Clock clock) {
        if (rotationUtcHour < 0 || rotationUtcHour > 23) {
            throw new IllegalArgumentException(
                    "rotationUtcHour must be 0..23, got " + rotationUtcHour);
        }
        if (segmentMaxBytes <= 1_048_576L) {
            throw new IllegalArgumentException(
                    "segmentMaxBytes must be > 1 MiB (1048576), got " + segmentMaxBytes);
        }
        this.rotationUtcHour = rotationUtcHour;
        this.segmentMaxBytes = segmentMaxBytes;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public int rotationUtcHour() {
        return rotationUtcHour;
    }

    public long segmentMaxBytes() {
        return segmentMaxBytes;
    }

    /**
     * Decide whether the active segment should rotate.
     *
     * @param activeSegmentSizeBytes current size of the active segment in bytes
     * @param activeSegmentLastRotatedAt {@link Instant} at which the most recent rotation occurred
     *     (or the producer started the active segment if no rotation has happened yet); used to
     *     prevent the time-based trigger firing more than once per day
     * @return the trigger to fire, or {@link Trigger#NONE} if no rotation is needed
     */
    public Trigger shouldRotate(long activeSegmentSizeBytes, Instant activeSegmentLastRotatedAt) {
        Objects.requireNonNull(activeSegmentLastRotatedAt, "activeSegmentLastRotatedAt");
        if (activeSegmentSizeBytes < 0) {
            throw new IllegalArgumentException(
                    "activeSegmentSizeBytes must be non-negative: " + activeSegmentSizeBytes);
        }
        // Size-based first — it's a strict capacity bound; we should rotate before the next append
        // even if the time-based trigger hasn't fired yet.
        if (activeSegmentSizeBytes > segmentMaxBytes) {
            return Trigger.SIZE_BASED;
        }
        // Time-based: is the current UTC time at or past today's rotation moment AND the segment
        // wasn't already rotated at or after that moment?
        Instant now = clock.instant();
        Instant todayRotationMoment = mostRecentRotationMomentAtOrBefore(now);
        if (!activeSegmentLastRotatedAt.isBefore(todayRotationMoment)) {
            // The segment was created (or last rotated) at or after today's rotation moment.
            // Don't fire again until tomorrow's rotation moment.
            return Trigger.NONE;
        }
        if (!now.isBefore(todayRotationMoment)) {
            return Trigger.TIME_BASED;
        }
        return Trigger.NONE;
    }

    /** The most recent UTC instant at or before {@code now} when a rotation should have fired. */
    Instant mostRecentRotationMomentAtOrBefore(Instant now) {
        ZonedDateTime nowUtc = now.atZone(ZoneOffset.UTC);
        ZonedDateTime todayRotation =
                nowUtc.withHour(rotationUtcHour).withMinute(0).withSecond(0).withNano(0);
        if (todayRotation.isAfter(nowUtc)) {
            // Today's rotation hour hasn't arrived yet; the most recent rotation moment was
            // yesterday at the same hour.
            todayRotation = todayRotation.minus(Duration.ofDays(1));
        }
        return todayRotation.toInstant();
    }
}
