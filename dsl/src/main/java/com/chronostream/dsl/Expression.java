package com.chronostream.dsl;

import java.util.List;
import java.util.Objects;

/**
 * Typed expression tree produced by the semantic analyser.
 */
public sealed interface Expression {

    /**
     * Returns the resolved value type.
     *
     * @return expression type
     */
    ValueType type();

    /**
     * Returns the source range of the expression.
     *
     * @return source span
     */
    SourceSpan span();

    /**
     * Numeric literal.
     *
     * @param value literal value
     * @param span  source span
     */
    record NumberLiteral(double value, SourceSpan span) implements Expression {

        /**
         * Validates the literal.
         */
        public NumberLiteral {
            if (!Double.isFinite(value)) {
                throw new IllegalArgumentException("numeric literal must be finite");
            }
            Objects.requireNonNull(span, "span must not be null");
        }

        @Override
        public ValueType type() {
            return ValueType.NUMBER;
        }
    }

    /**
     * String literal with escapes already decoded.
     *
     * @param value decoded value
     * @param span  source span
     */
    record StringLiteral(String value, SourceSpan span) implements Expression {

        /**
         * Validates the literal.
         */
        public StringLiteral {
            Objects.requireNonNull(value, "value must not be null");
            Objects.requireNonNull(span, "span must not be null");
        }

        @Override
        public ValueType type() {
            return ValueType.STRING;
        }
    }

    /**
     * Boolean literal.
     *
     * @param value literal value
     * @param span  source span
     */
    record BooleanLiteral(boolean value, SourceSpan span) implements Expression {

        /**
         * Validates the literal.
         */
        public BooleanLiteral {
            Objects.requireNonNull(span, "span must not be null");
        }

        @Override
        public ValueType type() {
            return ValueType.BOOLEAN;
        }
    }

    /**
     * Reference to an event field, group key or aggregate alias.
     *
     * @param name field name
     * @param type resolved type
     * @param span source span
     */
    record Field(String name, ValueType type, SourceSpan span) implements Expression {

        /**
         * Validates the field reference.
         */
        public Field {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("field name must not be blank");
            }
            Objects.requireNonNull(type, "type must not be null");
            Objects.requireNonNull(span, "span must not be null");
        }
    }

    /**
     * Unary operation.
     *
     * @param operator operator
     * @param operand  operand expression
     * @param type     result type
     * @param span     source span
     */
    record Unary(UnaryOperator operator, Expression operand, ValueType type, SourceSpan span)
            implements Expression {

        /**
         * Validates the node.
         */
        public Unary {
            Objects.requireNonNull(operator, "operator must not be null");
            Objects.requireNonNull(operand, "operand must not be null");
            Objects.requireNonNull(type, "type must not be null");
            Objects.requireNonNull(span, "span must not be null");
        }
    }

    /**
     * Binary operation.
     *
     * @param operator operator
     * @param left     left operand
     * @param right    right operand
     * @param type     result type
     * @param span     source span
     */
    record Binary(BinaryOperator operator, Expression left, Expression right, ValueType type, SourceSpan span)
            implements Expression {

        /**
         * Validates the node.
         */
        public Binary {
            Objects.requireNonNull(operator, "operator must not be null");
            Objects.requireNonNull(left, "left must not be null");
            Objects.requireNonNull(right, "right must not be null");
            Objects.requireNonNull(type, "type must not be null");
            Objects.requireNonNull(span, "span must not be null");
        }
    }

    /**
     * Call to a numeric scalar function.
     *
     * @param function  called function
     * @param arguments ordered arguments
     * @param type      result type
     * @param span      source span
     */
    record FunctionCall(ScalarFunction function, List<Expression> arguments, ValueType type, SourceSpan span)
            implements Expression {

        /**
         * Validates and copies the call.
         */
        public FunctionCall {
            Objects.requireNonNull(function, "function must not be null");
            Objects.requireNonNull(arguments, "arguments must not be null");
            Objects.requireNonNull(type, "type must not be null");
            Objects.requireNonNull(span, "span must not be null");
            arguments = List.copyOf(arguments);
        }
    }
}
