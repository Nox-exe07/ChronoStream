package com.chronostream.runtime;

import java.util.List;
import java.util.Objects;

/**
 * Deterministically ordered window identity.
 *
 * @param startMillis inclusive start
 * @param endMillis   exclusive end
 * @param groupValues group key values in declaration order
 */
record WindowKey(long startMillis, long endMillis, List<RuntimeValue> groupValues)
        implements Comparable<WindowKey> {

    WindowKey {
        if (endMillis <= startMillis) {
            throw new IllegalArgumentException("window end must be after start");
        }
        Objects.requireNonNull(groupValues, "groupValues must not be null");
        groupValues = List.copyOf(groupValues);
        for (RuntimeValue value : groupValues) {
            Objects.requireNonNull(value, "groupValues must not contain null");
        }
    }

    @Override
    public int compareTo(WindowKey other) {
        int byEnd = Long.compare(endMillis, other.endMillis);
        if (byEnd != 0) {
            return byEnd;
        }
        int byStart = Long.compare(startMillis, other.startMillis);
        if (byStart != 0) {
            return byStart;
        }
        int shared = Math.min(groupValues.size(), other.groupValues.size());
        for (int i = 0; i < shared; i++) {
            int byGroup = groupValues.get(i).compareTo(other.groupValues.get(i));
            if (byGroup != 0) {
                return byGroup;
            }
        }
        return Integer.compare(groupValues.size(), other.groupValues.size());
    }
}
