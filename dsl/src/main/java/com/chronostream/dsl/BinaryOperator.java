package com.chronostream.dsl;

/**
 * Operators that combine two expressions.
 */
public enum BinaryOperator {
    /** Short-circuit logical OR. */
    OR("or"),
    /** Short-circuit logical AND. */
    AND("and"),
    /** Equality. */
    EQ("=="),
    /** Inequality. */
    NE("!="),
    /** Less than. */
    LT("<"),
    /** Less than or equal. */
    LE("<="),
    /** Greater than. */
    GT(">"),
    /** Greater than or equal. */
    GE(">="),
    /** Numeric addition. */
    ADD("+"),
    /** Numeric subtraction. */
    SUBTRACT("-"),
    /** Numeric multiplication. */
    MULTIPLY("*"),
    /** Numeric division. */
    DIVIDE("/"),
    /** Numeric remainder. */
    MODULO("%");

    private final String symbol;

    BinaryOperator(String symbol) {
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

    /**
     * Returns whether this is {@code and} or {@code or}.
     *
     * @return {@code true} for logical operators
     */
    public boolean isLogical() {
        return this == AND || this == OR;
    }

    /**
     * Returns whether this is a comparison operator.
     *
     * @return {@code true} for equality and ordering operators
     */
    public boolean isComparison() {
        return switch (this) {
            case EQ, NE, LT, LE, GT, GE -> true;
            default -> false;
        };
    }

    /**
     * Returns whether this is an arithmetic operator.
     *
     * @return {@code true} for {@code + - * / %}
     */
    public boolean isArithmetic() {
        return switch (this) {
            case ADD, SUBTRACT, MULTIPLY, DIVIDE, MODULO -> true;
            default -> false;
        };
    }
}
