package com.chronostream.runtime;

import com.chronostream.dsl.BinaryOperator;
import com.chronostream.dsl.Expression;
import com.chronostream.dsl.ScalarFunction;
import com.chronostream.dsl.UnaryOperator;
import com.chronostream.dsl.ValueType;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.chronostream.runtime.RuntimeTestSupport.SPAN;
import static com.chronostream.runtime.RuntimeTestSupport.bool;
import static com.chronostream.runtime.RuntimeTestSupport.field;
import static com.chronostream.runtime.RuntimeTestSupport.number;
import static com.chronostream.runtime.RuntimeTestSupport.numberLiteral;
import static com.chronostream.runtime.RuntimeTestSupport.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExpressionEvaluatorTest {

    @Test
    void evaluatesArithmeticAndMissingFields() {
        Expression expression = new Expression.Binary(
                BinaryOperator.ADD,
                new Expression.Binary(
                        BinaryOperator.MULTIPLY,
                        field("temperature", ValueType.NUMBER),
                        numberLiteral(2),
                        ValueType.NUMBER,
                        SPAN),
                numberLiteral(1),
                ValueType.NUMBER,
                SPAN);
        RuntimeValue result = ExpressionEvaluator.evaluate(
                expression, Map.of("temperature", number(3)));
        assertEquals(7.0, value(result), 1e-12);
        assertTrue(ExpressionEvaluator.evaluate(
                field("missing", ValueType.NUMBER), Map.of()).isNull());
    }

    @Test
    void divisionAndModuloByZeroReturnNull() {
        assertEquals(RuntimeValue.NULL, binary(BinaryOperator.DIVIDE, number(1), number(0)));
        assertEquals(RuntimeValue.NULL, binary(BinaryOperator.MODULO, number(1), number(0)));
    }

    @Test
    void usesThreeValuedLogic() {
        assertEquals(bool(false), logical(and(nullValue(), boolLiteral(false))));
        assertEquals(bool(true), logical(or(nullValue(), boolLiteral(true))));
        assertEquals(RuntimeValue.NULL, logical(and(nullValue(), boolLiteral(true))));
        assertEquals(RuntimeValue.NULL, logical(or(nullValue(), boolLiteral(false))));
        assertEquals(RuntimeValue.NULL, ExpressionEvaluator.evaluate(
                new Expression.Unary(UnaryOperator.NOT, nullValue(), ValueType.BOOLEAN, SPAN),
                Map.of()));
    }

    @Test
    void shortCircuitsLogicalOperators() {
        assertEquals(bool(false), logical(and(boolLiteral(false), missingBoolean())));
        assertEquals(bool(true), logical(or(boolLiteral(true), missingBoolean())));
    }

    @Test
    void evaluatesEqualityAndOrdering() {
        assertEquals(bool(true), binary(BinaryOperator.EQ, text("a"), text("a")));
        assertEquals(bool(true), binary(BinaryOperator.NE, text("a"), text("b")));
        assertEquals(bool(true), binary(BinaryOperator.LT, number(1), number(2)));
        assertEquals(bool(true), binary(BinaryOperator.GE, number(2), number(2)));
        assertEquals(RuntimeValue.NULL,
                binary(BinaryOperator.EQ, RuntimeValue.NULL, text("a")));
    }

    @Test
    void evaluatesScalarFunctions() {
        assertEquals(3.0, value(call(ScalarFunction.ABS, number(-3))), 1e-12);
        assertEquals(3.0, value(call(ScalarFunction.SQRT, number(9))), 1e-12);
        assertEquals(2.0, value(call(ScalarFunction.LOG10, number(100))), 1e-12);
        assertEquals(3.0, value(call(ScalarFunction.ROUND, number(2.6))), 1e-12);
        assertEquals(2.0, value(call(ScalarFunction.FLOOR, number(2.9))), 1e-12);
        assertEquals(3.0, value(call(ScalarFunction.CEIL, number(2.1))), 1e-12);
        assertEquals(3.0, value(call(ScalarFunction.CLAMP, number(5), number(0), number(3))), 1e-12);
        assertEquals(8.0, value(call(ScalarFunction.POW, number(2), number(3))), 1e-12);
        assertEquals(1.0, value(call(ScalarFunction.MIN, number(1), number(2))), 1e-12);
        assertEquals(2.0, value(call(ScalarFunction.MAX, number(1), number(2))), 1e-12);
    }

    @Test
    void invalidFunctionDomainsReturnNull() {
        assertTrue(call(ScalarFunction.SQRT, number(-1)).isNull());
        assertTrue(call(ScalarFunction.LOG, number(0)).isNull());
        assertTrue(call(ScalarFunction.CLAMP, number(5), number(3), number(1)).isNull());
        assertTrue(call(ScalarFunction.POW, number(-1), number(0.5)).isNull());
    }

    @Test
    void comparisonsWithTextOrderingReturnNull() {
        assertTrue(binary(BinaryOperator.LT, text("a"), text("b")).isNull());
    }

    @Test
    void isTrueRequiresBooleanTrue() {
        assertTrue(ExpressionEvaluator.isTrue(bool(true)));
        assertTrue(ExpressionEvaluator.isFalse(bool(false)));
        assertTrue(!ExpressionEvaluator.isTrue(RuntimeValue.NULL));
        assertTrue(!ExpressionEvaluator.isTrue(number(1)));
    }

    private static RuntimeValue logical(Expression expression) {
        return ExpressionEvaluator.evaluate(expression, Map.of());
    }

    private static Expression and(Expression left, Expression right) {
        return new Expression.Binary(BinaryOperator.AND, left, right, ValueType.BOOLEAN, SPAN);
    }

    private static Expression or(Expression left, Expression right) {
        return new Expression.Binary(BinaryOperator.OR, left, right, ValueType.BOOLEAN, SPAN);
    }

    private static Expression boolLiteral(boolean value) {
        return new Expression.BooleanLiteral(value, SPAN);
    }

    private static Expression nullValue() {
        return field("missing", ValueType.BOOLEAN);
    }

    private static Expression missingBoolean() {
        return field("missing", ValueType.BOOLEAN);
    }

    private static RuntimeValue binary(
            BinaryOperator operator,
            RuntimeValue left,
            RuntimeValue right) {
        Expression expression = new Expression.Binary(
                operator,
                literal(left),
                literal(right),
                ValueType.BOOLEAN,
                SPAN);
        return ExpressionEvaluator.evaluate(expression, Map.of());
    }

    private static RuntimeValue call(ScalarFunction function, RuntimeValue... arguments) {
        List<Expression> expressions = Arrays.stream(arguments)
                .map(ExpressionEvaluatorTest::literal)
                .toList();
        Expression expression = new Expression.FunctionCall(
                function,
                expressions,
                ValueType.NUMBER,
                SPAN);
        return ExpressionEvaluator.evaluate(expression, Map.of());
    }

    private static Expression literal(RuntimeValue value) {
        return switch (value) {
            case RuntimeValue.Text text -> new Expression.StringLiteral(text.value(), SPAN);
            case RuntimeValue.Number number -> new Expression.NumberLiteral(number.value(), SPAN);
            case RuntimeValue.Bool bool -> new Expression.BooleanLiteral(bool.value(), SPAN);
            case RuntimeValue.Null ignored -> field("missing", ValueType.NUMBER);
        };
    }

    private static double value(RuntimeValue value) {
        return ((RuntimeValue.Number) value).value();
    }
}
