package com.chronostream.runtime;

import com.chronostream.dsl.AggregateFunction;
import com.chronostream.dsl.Aggregation;
import com.chronostream.dsl.Expression;
import com.chronostream.dsl.ValueType;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;

import static com.chronostream.runtime.RuntimeTestSupport.SPAN;
import static com.chronostream.runtime.RuntimeTestSupport.field;
import static com.chronostream.runtime.RuntimeTestSupport.number;
import static com.chronostream.runtime.RuntimeTestSupport.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AggregationAccumulatorTest {

    @Test
    void computesNumericAggregations() {
        assertEquals(6.0, result(AggregateFunction.SUM, 1, 2, 3));
        assertEquals(2.0, result(AggregateFunction.AVG, 1, 2, 3));
        assertEquals(1.0, result(AggregateFunction.MIN, 1, 2, 3));
        assertEquals(3.0, result(AggregateFunction.MAX, 1, 2, 3));
        assertEquals(Math.sqrt(2.0 / 3.0), result(AggregateFunction.STDDEV, 1, 2, 3), 1e-12);
    }

    @Test
    void countWithoutArgumentCountsRows() {
        AggregationAccumulator accumulator = accumulator(
                AggregateFunction.COUNT, Optional.empty());
        accumulator.add(Map.of());
        accumulator.add(Map.of("x", RuntimeValue.NULL));
        assertEquals(number(2), accumulator.result());
    }

    @Test
    void countWithArgumentCountsNonNullValuesOnly() {
        AggregationAccumulator accumulator = accumulator(
                AggregateFunction.COUNT,
                Optional.of(field("x", ValueType.NUMBER)));
        accumulator.add(Map.of("x", number(1)));
        accumulator.add(Map.of());
        accumulator.add(Map.of("x", text("value")));
        assertEquals(number(2), accumulator.result());
    }

    @Test
    void ignoresMissingArgumentsAndReturnsNullForEmptyWindow() {
        AggregationAccumulator accumulator = accumulator(
                AggregateFunction.AVG,
                Optional.of(field("x", ValueType.NUMBER)));
        accumulator.add(Map.of());
        assertTrue(accumulator.result().isNull());
    }

    @Test
    void countOnEmptyWindowIsZero() {
        AggregationAccumulator accumulator = accumulator(
                AggregateFunction.COUNT, Optional.empty());
        assertEquals(number(0), accumulator.result());
    }

    @Test
    void sumOverflowBecomesNull() {
        AggregationAccumulator accumulator = accumulator(
                AggregateFunction.SUM,
                Optional.of(field("x", ValueType.NUMBER)));
        accumulator.add(Map.of("x", new RuntimeValue.Number(Double.MAX_VALUE)));
        accumulator.add(Map.of("x", new RuntimeValue.Number(Double.MAX_VALUE)));
        assertTrue(accumulator.result().isNull());
    }

    private static double result(AggregateFunction function, double... values) {
        AggregationAccumulator accumulator = accumulator(
                function,
                Optional.of(field("x", ValueType.NUMBER)));
        for (double value : values) {
            accumulator.add(Map.of("x", number(value)));
        }
        return ((RuntimeValue.Number) accumulator.result()).value();
    }

    private static AggregationAccumulator accumulator(
            AggregateFunction function,
            Optional<Expression> argument) {
        return new AggregationAccumulator(new Aggregation(
                "result", function, argument, ValueType.NUMBER, SPAN));
    }
}
