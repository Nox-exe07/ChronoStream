package com.chronostream.core.time;

/**
 * Half-open event-time interval {@code [fromMillisInclusive, toMillisExclusive)}.
 *
 * <p>Half-open ranges compose cleanly: adjacent windows neither overlap nor lose
 * events at their boundary.</p>
 *
 * @param fromMillisInclusive lower bound, inclusive
 * @param toMillisExclusive   upper bound, exclusive
 */
public record TimeRange(long fromMillisInclusive, long toMillisExclusive) {

    /**
     * Validates the interval bounds.
     */
    public TimeRange {
        if (fromMillisInclusive < 0) {
            throw new IllegalArgumentException(
                    "fromMillisInclusive must be non-negative, got " + fromMillisInclusive);
        }
        if (toMillisExclusive < fromMillisInclusive) {
            throw new IllegalArgumentException(
                    "toMillisExclusive (" + toMillisExclusive + ") must be >= fromMillisInclusive ("
                            + fromMillisInclusive + ")");
        }
    }

    /**
     * Tests whether a timestamp falls inside this range.
     *
     * @param timestampMillis event timestamp
     * @return {@code true} for {@code from <= timestamp < to}
     */
    public boolean contains(long timestampMillis) {
        return timestampMillis >= fromMillisInclusive && timestampMillis < toMillisExclusive;
    }

    /**
     * Tests whether two half-open ranges share at least one timestamp.
     *
     * @param other other range
     * @return {@code true} when the ranges intersect
     */
    public boolean overlaps(TimeRange other) {
        return fromMillisInclusive < other.toMillisExclusive && other.fromMillisInclusive < toMillisExclusive;
    }

    /**
     * Returns the width of the range.
     *
     * @return {@code toMillisExclusive - fromMillisInclusive}
     */
    public long durationMillis() {
        return toMillisExclusive - fromMillisInclusive;
    }

    /**
     * Returns whether the range contains no timestamps.
     *
     * @return {@code true} when {@code from == to}
     */
    public boolean isEmpty() {
        return fromMillisInclusive == toMillisExclusive;
    }
}
