package com.chronostream.runtime;

/**
 * Immutable value passed between expressions, aggregations and output records.
 *
 * <p>Null is represented by {@link #NULL} rather than a Java {@code null}. Number
 * values must be finite so that serialized output is stable across runs.</p>
 */
public sealed interface RuntimeValue
        permits RuntimeValue.Text, RuntimeValue.Number, RuntimeValue.Bool, RuntimeValue.Null {

    /** The null value. */
    Null NULL = Null.INSTANCE;

    /**
     * Creates a numeric value, or null when the value is not finite.
     *
     * @param value candidate value
     * @return a number or {@link #NULL}
     */
    static RuntimeValue numberOrNull(double value) {
        return Double.isFinite(value) ? new Number(value) : NULL;
    }

    /**
     * Quotes a string as a deterministic JSON string literal.
     *
     * @param value text to quote
     * @return JSON string including surrounding quotes
     */
    static String jsonString(String value) {
        StringBuilder result = new StringBuilder(value.length() + 2);
        result.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> result.append("\\\"");
                case '\\' -> result.append("\\\\");
                case '\b' -> result.append("\\b");
                case '\f' -> result.append("\\f");
                case '\n' -> result.append("\\n");
                case '\r' -> result.append("\\r");
                case '\t' -> result.append("\\t");
                default -> {
                    if (c < 0x20) {
                        result.append("\\u");
                        String hex = Integer.toHexString(c);
                        for (int pad = hex.length(); pad < 4; pad++) {
                            result.append('0');
                        }
                        result.append(hex);
                    } else {
                        result.append(c);
                    }
                }
            }
        }
        return result.append('"').toString();
    }

    /**
     * Returns whether this is {@link #NULL}.
     *
     * @return {@code true} for null
     */
    default boolean isNull() {
        return this == NULL;
    }

    /**
     * Returns the deterministic JSON representation.
     *
     * @return JSON literal
     */
    String jsonLiteral();

    /**
     * Returns a human-readable type name.
     *
     * @return value type
     */
    String typeName();

    /**
     * Compares values by type rank then natural value order for deterministic
     * group and window ordering.
     *
     * @param other other value
     * @return negative, zero or positive comparison result
     */
    default int compareTo(RuntimeValue other) {
        int rank = Integer.compare(rank(), other.rank());
        if (rank != 0) {
            return rank;
        }
        return switch (this) {
            case Text text -> text.value().compareTo(((Text) other).value());
            case Number number -> Double.compare(number.value(), ((Number) other).value());
            case Bool bool -> Boolean.compare(bool.value(), ((Bool) other).value());
            case Null ignored -> 0;
        };
    }

    private int rank() {
        return switch (this) {
            case Null ignored -> 0;
            case Bool ignored -> 1;
            case Number ignored -> 2;
            case Text ignored -> 3;
        };
    }

    /**
     * Text value.
     *
     * @param value non-null text
     */
    record Text(String value) implements RuntimeValue {

        /**
         * Validates the text.
         */
        public Text {
            if (value == null) {
                throw new IllegalArgumentException("text value must not be null");
            }
        }

        @Override
        public String jsonLiteral() {
            return jsonString(value);
        }

        @Override
        public String typeName() {
            return "text";
        }
    }

    /**
     * Finite numeric value.
     *
     * @param value finite number
     */
    record Number(double value) implements RuntimeValue {

        /**
         * Validates and normalizes the number.
         */
        public Number {
            if (!Double.isFinite(value)) {
                throw new IllegalArgumentException("number must be finite, got " + value);
            }
            value = value == 0.0 ? 0.0 : value;
        }

        @Override
        public String jsonLiteral() {
            return Double.toString(value);
        }

        @Override
        public String typeName() {
            return "number";
        }
    }

    /**
     * Boolean value.
     *
     * @param value boolean value
     */
    record Bool(boolean value) implements RuntimeValue {

        @Override
        public String jsonLiteral() {
            return Boolean.toString(value);
        }

        @Override
        public String typeName() {
            return "boolean";
        }
    }

    /**
     * Null sentinel.
     */
    enum Null implements RuntimeValue {
        /** The only null instance. */
        INSTANCE;

        @Override
        public String jsonLiteral() {
            return "null";
        }

        @Override
        public String typeName() {
            return "null";
        }
    }
}
