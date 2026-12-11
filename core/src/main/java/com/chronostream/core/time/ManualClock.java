package com.chronostream.core.time;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Deterministic, settable clock used by replay and tests.
 *
 * <p>The clock never advances on its own. Callers move it explicitly, which
 * removes wall-clock jitter from replay runs.</p>
 */
public final class ManualClock implements Clock {

    private final AtomicLong millis;

    /**
     * Creates a clock positioned at the given epoch millisecond.
     *
     * @param startMillis initial time, must be non-negative
     */
    public ManualClock(long startMillis) {
        if (startMillis < 0) {
            throw new IllegalArgumentException("startMillis must be non-negative, got " + startMillis);
        }
        this.millis = new AtomicLong(startMillis);
    }

    /**
     * Creates a clock positioned at the Unix epoch.
     *
     * @return clock at {@code 0L}
     */
    public static ManualClock atEpoch() {
        return new ManualClock(0L);
    }

    @Override
    public long nowMillis() {
        return millis.get();
    }

    /**
     * Moves the clock to an absolute time. Moving backwards is allowed so tests
     * can exercise clock-skew behaviour.
     *
     * @param epochMillis new time in epoch milliseconds
     */
    public void setMillis(long epochMillis) {
        if (epochMillis < 0) {
            throw new IllegalArgumentException("epochMillis must be non-negative, got " + epochMillis);
        }
        millis.set(epochMillis);
    }

    /**
     * Advances the clock by a number of milliseconds.
     *
     * @param deltaMillis non-negative number of milliseconds to add
     */
    public void advanceMillis(long deltaMillis) {
        if (deltaMillis < 0) {
            throw new IllegalArgumentException("deltaMillis must be non-negative, got " + deltaMillis);
        }
        millis.addAndGet(deltaMillis);
    }

    /**
     * Advances the clock by a duration.
     *
     * @param duration non-negative duration
     */
    public void advance(Duration duration) {
        Objects.requireNonNull(duration, "duration must not be null");
        if (duration.isNegative()) {
            throw new IllegalArgumentException("duration must be non-negative");
        }
        advanceMillis(duration.toMillis());
    }
}
