package com.chronostream.core.time;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClockAndTimeTest {

    @Test
    void manualClockStartsWhereAsked() {
        ManualClock clock = new ManualClock(1_000L);
        assertEquals(1_000L, clock.nowMillis());

        clock.advanceMillis(250L);
        assertEquals(1_250L, clock.nowMillis());

        clock.advance(Duration.ofSeconds(2));
        assertEquals(3_250L, clock.nowMillis());

        clock.setMillis(10L);
        assertEquals(10L, clock.nowMillis());
    }

    @Test
    void manualClockRejectsInvalidMovement() {
        assertThrows(IllegalArgumentException.class, () -> new ManualClock(-1L));
        ManualClock clock = new ManualClock(1L);
        assertThrows(IllegalArgumentException.class, () -> clock.advanceMillis(-1L));
        assertThrows(IllegalArgumentException.class, () -> clock.advance(Duration.ofMillis(-1)));
        assertThrows(IllegalArgumentException.class, () -> clock.setMillis(-1L));
    }

    @Test
    void timeRangeIsHalfOpen() {
        TimeRange range = new TimeRange(100L, 200L);

        assertTrue(range.contains(100L));
        assertTrue(range.contains(199L));
        assertFalse(range.contains(200L));
        assertFalse(range.contains(99L));
        assertEquals(100L, range.durationMillis());
        assertFalse(range.isEmpty());
    }

    @Test
    void timeRangeOverlapUsesHalfOpenBounds() {
        TimeRange first = new TimeRange(0L, 100L);
        TimeRange touching = new TimeRange(100L, 200L);
        TimeRange overlapping = new TimeRange(99L, 101L);

        assertFalse(first.overlaps(touching));
        assertTrue(first.overlaps(overlapping));
        assertTrue(overlapping.overlaps(first));
    }

    @Test
    void timeRangeRejectsInvalidBounds() {
        assertThrows(IllegalArgumentException.class, () -> new TimeRange(-1L, 10L));
        assertThrows(IllegalArgumentException.class, () -> new TimeRange(10L, 9L));
    }

    @Test
    void formatsIsoUtc() {
        assertEquals("1970-01-01T00:00:00Z", TimeUtils.formatIsoUtc(0L));
        assertEquals("2024-01-01T00:00:00Z", TimeUtils.formatIsoUtc(1_704_067_200_000L));
        assertThrows(IllegalArgumentException.class, () -> TimeUtils.formatIsoUtc(-1L));
    }

    @Test
    void validatesAndAddsTimestamps() {
        assertEquals(5L, TimeUtils.requireNonNegative(5L, "ts"));
        assertThrows(IllegalArgumentException.class, () -> TimeUtils.requireNonNegative(-1L, "ts"));
        assertEquals(7L, TimeUtils.addExactMillis(3L, 4L));
        assertThrows(ArithmeticException.class, () -> TimeUtils.addExactMillis(Long.MAX_VALUE, 1L));
    }
}
