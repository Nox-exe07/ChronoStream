package com.chronostream.dsl;

import java.util.Objects;

/**
 * Half-open source range: {@code start} is inclusive and {@code end} is exclusive.
 *
 * @param start first character of the span
 * @param end   position immediately after the span
 */
public record SourceSpan(SourcePosition start, SourcePosition end) {

    /**
     * Validates and orders the span endpoints.
     */
    public SourceSpan {
        Objects.requireNonNull(start, "start must not be null");
        Objects.requireNonNull(end, "end must not be null");
        if (end.offset() < start.offset()) {
            throw new IllegalArgumentException("end offset must not precede start offset");
        }
    }

    /**
     * Creates a zero-length span at the supplied position.
     *
     * @param line   one-based line
     * @param column one-based column
     * @param offset zero-based character offset
     * @return a point span
     */
    public static SourceSpan point(int line, int column, int offset) {
        SourcePosition position = new SourcePosition(line, column, offset);
        return new SourceSpan(position, position);
    }

    /**
     * Returns the number of characters covered by this span.
     *
     * @return non-negative length
     */
    public int length() {
        return end.offset() - start.offset();
    }
}
