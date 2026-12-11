package com.chronostream.dsl;

import java.util.Objects;

/**
 * Event-time window declaration.
 */
public sealed interface WindowSpec {

    /**
     * Returns the window size in milliseconds.
     *
     * @return positive size
     */
    long sizeMillis();

    /**
     * Returns the source range of the declaration.
     *
     * @return source span
     */
    SourceSpan span();

    /**
     * Non-overlapping window that advances by its size.
     *
     * @param sizeMillis positive window size
     * @param span       source span
     */
    record Tumbling(long sizeMillis, SourceSpan span) implements WindowSpec {

        /**
         * Validates the window.
         */
        public Tumbling {
            if (sizeMillis <= 0) {
                throw new IllegalArgumentException("sizeMillis must be positive");
            }
            Objects.requireNonNull(span, "span must not be null");
        }
    }

    /**
     * Overlapping window that advances by {@code slideMillis}.
     *
     * @param sizeMillis  positive window size
     * @param slideMillis positive advance
     * @param span        source span
     */
    record Sliding(long sizeMillis, long slideMillis, SourceSpan span) implements WindowSpec {

        /**
         * Validates the window.
         */
        public Sliding {
            if (sizeMillis <= 0) {
                throw new IllegalArgumentException("sizeMillis must be positive");
            }
            if (slideMillis <= 0) {
                throw new IllegalArgumentException("slideMillis must be positive");
            }
            Objects.requireNonNull(span, "span must not be null");
        }
    }
}
