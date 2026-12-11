package com.chronostream.core.time;

import java.time.Instant;
import java.time.format.DateTimeFormatter;

/**
 * Small helpers for validating and rendering epoch-millisecond timestamps.
 */
public final class TimeUtils {

    private TimeUtils() {
    }

    /**
     * Validates a timestamp-like value.
     *
     * @param value value to check
     * @param name  field name used in the error message
     * @return the same value
     * @throws IllegalArgumentException when {@code value} is negative
     */
    public static long requireNonNegative(long value, String name) {
        if (value < 0) {
            throw new IllegalArgumentException(name + " must be non-negative, got " + value);
        }
        return value;
    }

    /**
     * Renders an epoch millisecond as an ISO-8601 UTC instant.
     *
     * @param epochMillis non-negative epoch milliseconds
     * @return ISO-8601 representation, for example {@code 2024-01-01T00:00:00Z}
     */
    public static String formatIsoUtc(long epochMillis) {
        requireNonNegative(epochMillis, "epochMillis");
        return DateTimeFormatter.ISO_INSTANT.format(Instant.ofEpochMilli(epochMillis));
    }

    /**
     * Adds two millisecond values, rejecting overflow.
     *
     * @param left  first value
     * @param right second value
     * @return the sum
     * @throws ArithmeticException when the sum overflows a {@code long}
     */
    public static long addExactMillis(long left, long right) {
        return Math.addExact(left, right);
    }
}
