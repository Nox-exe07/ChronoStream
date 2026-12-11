package com.chronostream.runtime;

import com.chronostream.dsl.Aggregation;

import java.util.List;
import java.util.Map;

/**
 * All accumulators belonging to one open window and group key.
 */
final class WindowState {

    private final AggregationAccumulator[] accumulators;

    WindowState(List<Aggregation> aggregations) {
        accumulators = new AggregationAccumulator[aggregations.size()];
        for (int i = 0; i < aggregations.size(); i++) {
            accumulators[i] = new AggregationAccumulator(aggregations.get(i));
        }
    }

    void add(Map<String, RuntimeValue> context) {
        for (AggregationAccumulator accumulator : accumulators) {
            accumulator.add(context);
        }
    }

    RuntimeValue result(int index) {
        return accumulators[index].result();
    }

    int size() {
        return accumulators.length;
    }
}
