package com.chronostream.dsl;

import java.util.Locale;

/**
 * Aggregations computed over a window.
 *
 * <p>{@link #COUNT} accepts zero or one argument; every other function requires
 * exactly one numeric argument. All aggregations produce {@link ValueType#NUMBER}.</p>
 */
public enum AggregateFunction {
    /** Arithmetic mean. */
    AVG("avg", 1, 1),
    /** Minimum value. */
    MIN("min", 1, 1),
    /** Maximum value. */
    MAX("max", 1, 1),
    /** Sum of values. */
    SUM("sum", 1, 1),
    /** Number of rows, optionally over a non-null expression. */
    COUNT("count", 0, 1),
    /** Population standard deviation. */
    STDDEV("stddev", 1, 1);

    private final String keyword;
    private final int minArity;
    private final int maxArity;

    AggregateFunction(String keyword, int minArity, int maxArity) {
        this.keyword = keyword;
        this.minArity = minArity;
        this.maxArity = maxArity;
    }

    /**
     * Returns the canonical lowercase keyword.
     *
     * @return function keyword
     */
    public String keyword() {
        return keyword;
    }

    /**
     * Returns the minimum argument count.
     *
     * @return minimum arity
     */
    public int minArity() {
        return minArity;
    }

    /**
     * Returns the maximum argument count.
     *
     * @return maximum arity
     */
    public int maxArity() {
        return maxArity;
    }

    /**
     * Returns whether the supplied argument count is accepted.
     *
     * @param arity argument count
     * @return {@code true} when the call is well formed
     */
    public boolean supportsArity(int arity) {
        return arity >= minArity && arity <= maxArity;
    }

    /**
     * Returns whether arguments must be numeric.
     *
     * @return {@code true} except for {@link #COUNT}
     */
    public boolean requiresNumericArgument() {
        return this != COUNT;
    }

    /**
     * Resolves a keyword written in any case.
     *
     * @param keyword source keyword
     * @return matching function
     * @throws IllegalArgumentException when the keyword is unknown
     */
    public static AggregateFunction fromKeyword(String keyword) {
        String normalized = keyword.toLowerCase(Locale.ROOT);
        for (AggregateFunction function : values()) {
            if (function.keyword.equals(normalized)) {
                return function;
            }
        }
        throw new IllegalArgumentException("unknown aggregate function '" + keyword + "'");
    }
}
