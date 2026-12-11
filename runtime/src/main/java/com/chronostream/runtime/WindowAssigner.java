package com.chronostream.runtime;

import com.chronostream.dsl.WindowSpec;

import java.util.ArrayList;
import java.util.List;

/**
 * Assigns an event timestamp to deterministic epoch-aligned windows.
 */
final class WindowAssigner {

    private final WindowSpec specification;
    private final int maxWindowsPerEvent;

    WindowAssigner(WindowSpec specification, RuntimeConfig config) {
        this.specification = specification;
        this.maxWindowsPerEvent = config.maxWindowsPerEvent();
    }

    List<WindowKey> assign(long timestampMillis, List<RuntimeValue> groupValues) {
        return switch (specification) {
            case WindowSpec.Tumbling tumbling -> List.of(tumbling(tumbling, timestampMillis, groupValues));
            case WindowSpec.Sliding sliding -> sliding(sliding, timestampMillis, groupValues);
        };
    }

    private static WindowKey tumbling(
            WindowSpec.Tumbling window,
            long timestampMillis,
            List<RuntimeValue> groupValues) {
        long size = window.sizeMillis();
        long start = Math.floorDiv(timestampMillis, size) * size;
        return new WindowKey(start, add(start, size), groupValues);
    }

    private List<WindowKey> sliding(
            WindowSpec.Sliding window,
            long timestampMillis,
            List<RuntimeValue> groupValues) {
        long size = window.sizeMillis();
        long slide = window.slideMillis();
        long lastStart = Math.floorDiv(timestampMillis, slide) * slide;
        long steps = (size - 1) / slide;
        long count = steps + 1;
        if (count > maxWindowsPerEvent) {
            throw new PipelineExecutionException(
                    "event belongs to " + count + " windows, exceeding maxWindowsPerEvent "
                            + maxWindowsPerEvent);
        }

        long firstStart = subtract(lastStart, multiply(steps, slide));
        List<WindowKey> keys = new ArrayList<>((int) count);
        for (int i = 0; i < count; i++) {
            long start = add(firstStart, multiply(i, slide));
            keys.add(new WindowKey(start, add(start, size), groupValues));
        }
        return keys;
    }

    private static long add(long left, long right) {
        try {
            return Math.addExact(left, right);
        } catch (ArithmeticException e) {
            throw new PipelineExecutionException("window bound overflow", e);
        }
    }

    private static long subtract(long left, long right) {
        try {
            return Math.subtractExact(left, right);
        } catch (ArithmeticException e) {
            throw new PipelineExecutionException("window bound overflow", e);
        }
    }

    private static long multiply(long left, long right) {
        try {
            return Math.multiplyExact(left, right);
        } catch (ArithmeticException e) {
            throw new PipelineExecutionException("window bound overflow", e);
        }
    }
}
