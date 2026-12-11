package com.chronostream.dsl;

/**
 * Operators that apply to a single expression.
 */
public enum UnaryOperator {
    /** Numeric negation. */
    NEGATE("-"),
    /** Logical negation. */
    NOT("not");

    private final String symbol;

    UnaryOperator(String symbol) {
        this.symbol = symbol;
    }

    /**
     * Returns the canonical source symbol.
     *
     * @return operator symbol
     */
    public String symbol() {
        return symbol;
    }
}
