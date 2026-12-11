package com.chronostream.dsl;

import java.util.Locale;

/**
 * Numeric functions available inside filters and expressions.
 *
 * <p>All arguments are numeric and every function returns a {@link ValueType#NUMBER}.</p>
 */
public enum ScalarFunction {
    /** Absolute value. */
    ABS("abs", 1, 1),
    /** Square root. */
    SQRT("sqrt", 1, 1),
    /** Natural logarithm. */
    LOG("log", 1, 1),
    /** Base-10 logarithm. */
    LOG10("log10", 1, 1),
    /** Exponential function. */
    EXP("exp", 1, 1),
    /** Round to the nearest integer. */
    ROUND("round", 1, 1),
    /** Largest integer not greater than the value. */
    FLOOR("floor", 1, 1),
    /** Smallest integer not less than the value. */
    CEIL("ceil", 1, 1),
    /** Clamp to an inclusive range. */
    CLAMP("clamp", 3, 3),
    /** Raise the first argument to the power of the second. */
    POW("pow", 2, 2),
    /** Smaller of two values. */
    MIN("min", 2, 2),
    /** Larger of two values. */
    MAX("max", 2, 2);

    private final String keyword;
    private final int minArity;
    private final int maxArity;

    ScalarFunction(String keyword, int minArity, int maxArity) {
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
     * Resolves a keyword written in any case.
     *
     * @param keyword source keyword
     * @return matching function
     * @throws IllegalArgumentException when the keyword is unknown
     */
    public static ScalarFunction fromKeyword(String keyword) {
        String normalized = keyword.toLowerCase(Locale.ROOT);
        for (ScalarFunction function : values()) {
            if (function.keyword.equals(normalized)) {
                return function;
            }
        }
        throw new IllegalArgumentException("unknown scalar function '" + keyword + "'");
    }
}
