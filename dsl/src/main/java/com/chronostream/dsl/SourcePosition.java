package com.chronostream.dsl;

/**
 * A one-based line and column position plus a zero-based character offset.
 *
 * @param line   one-based line number
 * @param column one-based column number
 * @param offset zero-based character offset in the source
 */
public record SourcePosition(int line, int column, int offset) {

    /**
     * Validates the position.
     */
    public SourcePosition {
        if (line < 1) {
            throw new IllegalArgumentException("line must be >= 1, got " + line);
        }
        if (column < 1) {
            throw new IllegalArgumentException("column must be >= 1, got " + column);
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be >= 0, got " + offset);
        }
    }
}
