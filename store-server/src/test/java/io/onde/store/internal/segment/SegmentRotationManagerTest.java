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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.store.internal.segment.SegmentRotationManager.Trigger;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

class SegmentRotationManagerTest {

    private static final long ONE_MIB = 1_048_576L;
    private static final long TEN_MIB = 10L * ONE_MIB;

    @Test
    void rejectsRotationHourOutOfRange() {
        assertThatThrownBy(() -> new SegmentRotationManager(-1, TEN_MIB))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rotationUtcHour");
        assertThatThrownBy(() -> new SegmentRotationManager(24, TEN_MIB))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rotationUtcHour");
    }

    @Test
    void rejectsSegmentMaxBytesTooSmall() {
        assertThatThrownBy(() -> new SegmentRotationManager(0, ONE_MIB))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("segmentMaxBytes");
        assertThatThrownBy(() -> new SegmentRotationManager(0, ONE_MIB - 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void sizeTriggerFiresWhenSegmentExceedsMax() {
        SegmentRotationManager m = new SegmentRotationManager(0, TEN_MIB);
        // Use a clock pinned to a moment well before the time trigger so size is the only
        // candidate.
        Instant now = Instant.parse("2026-05-08T18:00:00Z");
        Clock clock = Clock.fixed(now, ZoneOffset.UTC);
        m = new SegmentRotationManager(0, TEN_MIB, clock);
        // Active segment last rotated AFTER today's rotation moment (today's was 2026-05-08T00:00).
        Instant lastRotated = Instant.parse("2026-05-08T17:00:00Z");
        assertThat(m.shouldRotate(TEN_MIB + 1, lastRotated)).isEqualTo(Trigger.SIZE_BASED);
    }

    @Test
    void sizeTriggerDoesNotFireAtMaxBoundary() {
        Instant now = Instant.parse("2026-05-08T18:00:00Z");
        SegmentRotationManager m =
                new SegmentRotationManager(0, TEN_MIB, Clock.fixed(now, ZoneOffset.UTC));
        Instant lastRotated = Instant.parse("2026-05-08T17:00:00Z");
        // Exactly at the max — strictly greater is required to fire.
        assertThat(m.shouldRotate(TEN_MIB, lastRotated)).isEqualTo(Trigger.NONE);
    }

    @Test
    void timeTriggerFiresOnceAtConfiguredHour() {
        // rotation hour = 03:00 UTC; segment last rotated yesterday at 02:00 UTC.
        Instant now = Instant.parse("2026-05-08T03:00:00Z");
        SegmentRotationManager m =
                new SegmentRotationManager(3, TEN_MIB, Clock.fixed(now, ZoneOffset.UTC));
        Instant lastRotated = Instant.parse("2026-05-07T02:00:00Z");
        assertThat(m.shouldRotate(0L, lastRotated)).isEqualTo(Trigger.TIME_BASED);
    }

    @Test
    void timeTriggerSuppressedAfterAlreadyRotatedToday() {
        Instant now = Instant.parse("2026-05-08T18:00:00Z");
        SegmentRotationManager m =
                new SegmentRotationManager(0, TEN_MIB, Clock.fixed(now, ZoneOffset.UTC));
        // Segment rotated today at 04:00 UTC — after today's 00:00 rotation moment.
        Instant lastRotated = Instant.parse("2026-05-08T04:00:00Z");
        assertThat(m.shouldRotate(0L, lastRotated)).isEqualTo(Trigger.NONE);
    }

    @Test
    void timeTriggerNotFiredBeforeRotationMoment() {
        // rotation hour = 03:00 UTC; current time is 02:00 UTC; segment last rotated yesterday.
        Instant now = Instant.parse("2026-05-08T02:00:00Z");
        SegmentRotationManager m =
                new SegmentRotationManager(3, TEN_MIB, Clock.fixed(now, ZoneOffset.UTC));
        Instant lastRotated = Instant.parse("2026-05-07T05:00:00Z");
        // Today's 03:00 hasn't arrived yet, but yesterday's 03:00 was at 2026-05-07T03:00 — segment
        // rotated AFTER that (at 05:00), so no rotation pending.
        assertThat(m.shouldRotate(0L, lastRotated)).isEqualTo(Trigger.NONE);
    }

    @Test
    void timeTriggerFiresIfSegmentLastRotatedBeforePreviousDayMoment() {
        // rotation hour = 03:00 UTC; current time is 02:00 UTC (today); segment last rotated
        // at midnight yesterday — BEFORE yesterday's 03:00 rotation moment.
        Instant now = Instant.parse("2026-05-08T02:00:00Z");
        SegmentRotationManager m =
                new SegmentRotationManager(3, TEN_MIB, Clock.fixed(now, ZoneOffset.UTC));
        Instant lastRotated = Instant.parse("2026-05-07T00:00:00Z");
        // The most recent rotation moment ≤ now is yesterday at 03:00 (since today's hasn't
        // arrived).
        // Segment was last rotated BEFORE that moment, so a rotation is overdue.
        assertThat(m.shouldRotate(0L, lastRotated)).isEqualTo(Trigger.TIME_BASED);
    }

    @Test
    void sizeTriggerWinsOverTime() {
        // Both triggers would fire — size first (capacity is a hard bound).
        Instant now = Instant.parse("2026-05-08T03:00:00Z");
        SegmentRotationManager m =
                new SegmentRotationManager(3, TEN_MIB, Clock.fixed(now, ZoneOffset.UTC));
        Instant lastRotated = Instant.parse("2026-05-07T02:00:00Z");
        assertThat(m.shouldRotate(TEN_MIB + 1, lastRotated)).isEqualTo(Trigger.SIZE_BASED);
    }

    @Test
    void mostRecentRotationMomentTodayAtOrBeforeNow() {
        SegmentRotationManager m = new SegmentRotationManager(6, TEN_MIB);
        // 12:00 UTC, rotation at 06:00 — today's moment is 06:00.
        Instant now = Instant.parse("2026-05-08T12:00:00Z");
        assertThat(m.mostRecentRotationMomentAtOrBefore(now))
                .isEqualTo(Instant.parse("2026-05-08T06:00:00Z"));
    }

    @Test
    void mostRecentRotationMomentYesterdayWhenTodayHasntArrived() {
        SegmentRotationManager m = new SegmentRotationManager(20, TEN_MIB);
        // 10:00 UTC, rotation at 20:00 — yesterday's moment.
        Instant now = Instant.parse("2026-05-08T10:00:00Z");
        assertThat(m.mostRecentRotationMomentAtOrBefore(now))
                .isEqualTo(Instant.parse("2026-05-07T20:00:00Z"));
    }
}
