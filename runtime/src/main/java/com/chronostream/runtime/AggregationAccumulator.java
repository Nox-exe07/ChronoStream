package com.chronostream.runtime;

import com.chronostream.dsl.Aggregation;

import java.util.Map;

/**
 * Mutable accumulator for one aggregation in one window.
 */
final class AggregationAccumulator {

    private final Aggregation aggregation;
    private long count;
    private double sum;
    private double sumOfSquares;
    private double minimum = Double.POSITIVE_INFINITY;
    private double maximum = Double.NEGATIVE_INFINITY;

    AggregationAccumulator(Aggregation aggregation) {
        this.aggregation = aggregation;
    }

    void add(Map<String, RuntimeValue> context) {
        if (aggregation.argument().isEmpty()) {
            count++;
            return;
        }
        RuntimeValue value = ExpressionEvaluator.evaluate(aggregation.argument().orElseThrow(), context);
        if (value.isNull()) {
            return;
        }
        count++;
        if (value instanceof RuntimeValue.Number number) {
            double numeric = number.value();
            sum += numeric;
            sumOfSquares += numeric * numeric;
            minimum = Math.min(minimum, numeric);
            maximum = Math.max(maximum, numeric);
        }
    }

    RuntimeValue result() {
        return switch (aggregation.function()) {
            case COUNT -> new RuntimeValue.Number(count);
            case SUM -> count == 0 ? RuntimeValue.NULL : RuntimeValue.numberOrNull(sum);
            case AVG -> count == 0 ? RuntimeValue.NULL : RuntimeValue.numberOrNull(sum / count);
            case MIN -> count == 0 ? RuntimeValue.NULL : RuntimeValue.numberOrNull(minimum);
            case MAX -> count == 0 ? RuntimeValue.NULL : RuntimeValue.numberOrNull(maximum);
            case STDDEV -> standardDeviation();
        };
    }

    private RuntimeValue standardDeviation() {
        if (count == 0) {
            return RuntimeValue.NULL;
        }
        double mean = sum / count;
        double variance = sumOfSquares / count - mean * mean;
        if (variance < 0.0 && variance > -1e-9) {
            variance = 0.0;
        }
        if (variance < 0.0) {
            return RuntimeValue.NULL;
        }
        return RuntimeValue.numberOrNull(Math.sqrt(variance));
    }
}
