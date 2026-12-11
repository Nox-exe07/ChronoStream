package com.chronostream.runtime;

import com.chronostream.dsl.BinaryOperator;
import com.chronostream.dsl.Expression;
import com.chronostream.dsl.ScalarFunction;
import com.chronostream.dsl.UnaryOperator;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Evaluates typed DSL expressions against an event or output context.
 *
 * <p>Missing fields evaluate to null. Arithmetic and functions evaluate to null
 * on invalid domains or non-finite results, allowing a pipeline to skip a value
 * without aborting the run. Logical operators use three-valued logic.</p>
 */
public final class ExpressionEvaluator {

    private ExpressionEvaluator() {
    }

    /**
     * Evaluates an expression.
     *
     * @param expression typed expression
     * @param context    field values; missing fields are null
     * @return result value, never a Java {@code null}
     */
    public static RuntimeValue evaluate(Expression expression, Map<String, RuntimeValue> context) {
        Objects.requireNonNull(expression, "expression must not be null");
        Objects.requireNonNull(context, "context must not be null");
        return switch (expression) {
            case Expression.NumberLiteral number -> new RuntimeValue.Number(number.value());
            case Expression.StringLiteral text -> new RuntimeValue.Text(text.value());
            case Expression.BooleanLiteral bool -> new RuntimeValue.Bool(bool.value());
            case Expression.Field field -> {
                RuntimeValue value = context.get(field.name());
                yield value == null ? RuntimeValue.NULL : value;
            }
            case Expression.Unary unary -> unary(unary, context);
            case Expression.Binary binary -> binary(binary, context);
            case Expression.FunctionCall call -> function(call, context);
        };
    }

    /**
     * Returns whether a value is the boolean {@code true}.
     *
     * @param value value to test
     * @return {@code true} only for {@code Bool(true)}
     */
    public static boolean isTrue(RuntimeValue value) {
        return value instanceof RuntimeValue.Bool bool && bool.value();
    }

    /**
     * Returns whether a value is the boolean {@code false}.
     *
     * @param value value to test
     * @return {@code true} only for {@code Bool(false)}
     */
    public static boolean isFalse(RuntimeValue value) {
        return value instanceof RuntimeValue.Bool bool && !bool.value();
    }

    private static RuntimeValue unary(Expression.Unary unary, Map<String, RuntimeValue> context) {
        RuntimeValue operand = evaluate(unary.operand(), context);
        if (operand.isNull()) {
            return RuntimeValue.NULL;
        }
        if (unary.operator() == UnaryOperator.NEGATE) {
            if (operand instanceof RuntimeValue.Number number) {
                return RuntimeValue.numberOrNull(-number.value());
            }
            return RuntimeValue.NULL;
        }
        if (operand instanceof RuntimeValue.Bool bool) {
            return new RuntimeValue.Bool(!bool.value());
        }
        return RuntimeValue.NULL;
    }

    private static RuntimeValue binary(Expression.Binary binary, Map<String, RuntimeValue> context) {
        RuntimeValue left = evaluate(binary.left(), context);
        if (binary.operator() == BinaryOperator.AND || binary.operator() == BinaryOperator.OR) {
            return logical(binary.operator(), left, binary.right(), context);
        }
        RuntimeValue right = evaluate(binary.right(), context);
        return switch (binary.operator()) {
            case EQ -> equality(left, right, true);
            case NE -> equality(left, right, false);
            case LT, LE, GT, GE -> compare(binary.operator(), left, right);
            case ADD, SUBTRACT, MULTIPLY, DIVIDE, MODULO -> arithmetic(binary.operator(), left, right);
            case AND, OR -> throw new IllegalStateException("logical operator handled above");
        };
    }

    private static RuntimeValue logical(
            BinaryOperator operator,
            RuntimeValue left,
            Expression rightExpression,
            Map<String, RuntimeValue> context) {
        boolean and = operator == BinaryOperator.AND;
        if (left instanceof RuntimeValue.Bool leftBool) {
            if (and && !leftBool.value()) {
                return new RuntimeValue.Bool(false);
            }
            if (!and && leftBool.value()) {
                return new RuntimeValue.Bool(true);
            }
            RuntimeValue right = evaluate(rightExpression, context);
            if (right instanceof RuntimeValue.Bool rightBool) {
                return new RuntimeValue.Bool(rightBool.value());
            }
            return RuntimeValue.NULL;
        }
        if (!left.isNull()) {
            return RuntimeValue.NULL;
        }
        RuntimeValue right = evaluate(rightExpression, context);
        if (and && isFalse(right)) {
            return new RuntimeValue.Bool(false);
        }
        if (!and && isTrue(right)) {
            return new RuntimeValue.Bool(true);
        }
        return RuntimeValue.NULL;
    }

    private static RuntimeValue equality(
            RuntimeValue left,
            RuntimeValue right,
            boolean positive) {
        if (left.isNull() || right.isNull()) {
            return RuntimeValue.NULL;
        }
        boolean equal = left.equals(right);
        return new RuntimeValue.Bool(positive == equal);
    }

    private static RuntimeValue compare(
            BinaryOperator operator,
            RuntimeValue left,
            RuntimeValue right) {
        if (!(left instanceof RuntimeValue.Number leftNumber)
                || !(right instanceof RuntimeValue.Number rightNumber)) {
            return RuntimeValue.NULL;
        }
        int comparison = Double.compare(leftNumber.value(), rightNumber.value());
        return new RuntimeValue.Bool(switch (operator) {
            case LT -> comparison < 0;
            case LE -> comparison <= 0;
            case GT -> comparison > 0;
            case GE -> comparison >= 0;
            default -> throw new IllegalStateException("not an ordering operator: " + operator);
        });
    }

    private static RuntimeValue arithmetic(
            BinaryOperator operator,
            RuntimeValue left,
            RuntimeValue right) {
        if (!(left instanceof RuntimeValue.Number leftNumber)
                || !(right instanceof RuntimeValue.Number rightNumber)) {
            return RuntimeValue.NULL;
        }
        double leftValue = leftNumber.value();
        double rightValue = rightNumber.value();
        return switch (operator) {
            case ADD -> RuntimeValue.numberOrNull(leftValue + rightValue);
            case SUBTRACT -> RuntimeValue.numberOrNull(leftValue - rightValue);
            case MULTIPLY -> RuntimeValue.numberOrNull(leftValue * rightValue);
            case DIVIDE -> rightValue == 0.0
                    ? RuntimeValue.NULL
                    : RuntimeValue.numberOrNull(leftValue / rightValue);
            case MODULO -> rightValue == 0.0
                    ? RuntimeValue.NULL
                    : RuntimeValue.numberOrNull(leftValue % rightValue);
            default -> throw new IllegalStateException("not an arithmetic operator: " + operator);
        };
    }

    private static RuntimeValue function(
            Expression.FunctionCall call,
            Map<String, RuntimeValue> context) {
        List<RuntimeValue> arguments = new ArrayList<>(call.arguments().size());
        for (Expression argument : call.arguments()) {
            RuntimeValue value = evaluate(argument, context);
            if (value.isNull()) {
                return RuntimeValue.NULL;
            }
            arguments.add(value);
        }
        if (!call.function().supportsArity(arguments.size())) {
            return RuntimeValue.NULL;
        }
        double first = number(arguments.get(0));
        return switch (call.function()) {
            case ABS -> RuntimeValue.numberOrNull(Math.abs(first));
            case SQRT -> RuntimeValue.numberOrNull(Math.sqrt(first));
            case LOG -> RuntimeValue.numberOrNull(Math.log(first));
            case LOG10 -> RuntimeValue.numberOrNull(Math.log10(first));
            case EXP -> RuntimeValue.numberOrNull(Math.exp(first));
            case ROUND -> RuntimeValue.numberOrNull(Math.rint(first));
            case FLOOR -> RuntimeValue.numberOrNull(Math.floor(first));
            case CEIL -> RuntimeValue.numberOrNull(Math.ceil(first));
            case CLAMP -> clamp(first, number(arguments.get(1)), number(arguments.get(2)));
            case POW -> RuntimeValue.numberOrNull(Math.pow(first, number(arguments.get(1))));
            case MIN -> RuntimeValue.numberOrNull(Math.min(first, number(arguments.get(1))));
            case MAX -> RuntimeValue.numberOrNull(Math.max(first, number(arguments.get(1))));
        };
    }

    private static RuntimeValue clamp(double value, double minimum, double maximum) {
        if (maximum < minimum) {
            return RuntimeValue.NULL;
        }
        return RuntimeValue.numberOrNull(Math.max(minimum, Math.min(maximum, value)));
    }

    private static double number(RuntimeValue value) {
        if (value instanceof RuntimeValue.Number number) {
            return number.value();
        }
        throw new PipelineExecutionException(
                "expression expected a number but got " + value.typeName());
    }
}
