package com.chronostream.core.event;

import java.util.Collections;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.OptionalDouble;
import java.util.TreeMap;

/**
 * Immutable sensor measurement emitted by a simulated device.
 *
 * <p>Measurements are kept in a sorted, unmodifiable map so that encoding is
 * deterministic regardless of the insertion order used by the producer. Values
 * must be finite: {@link Double#NaN} and infinities are rejected because they
 * make alert comparisons and replay diffs non-deterministic.</p>
 *
 * @param deviceId        non-blank device identifier
 * @param timestampMillis non-negative event time in epoch milliseconds
 * @param measurements    finite numeric sensors keyed by non-blank names
 */
public record SensorEvent(String deviceId, long timestampMillis, Map<String, Double> measurements)
        implements TelemetryEvent {

    /**
     * Validates and defensively copies the event components.
     */
    public SensorEvent {
        if (deviceId == null || deviceId.isBlank()) {
            throw new IllegalArgumentException("deviceId must not be blank");
        }
        if (timestampMillis < 0) {
            throw new IllegalArgumentException("timestampMillis must be non-negative, got " + timestampMillis);
        }
        if (measurements == null) {
            throw new IllegalArgumentException("measurements must not be null");
        }

        TreeMap<String, Double> sorted = new TreeMap<>();
        for (Map.Entry<String, Double> entry : measurements.entrySet()) {
            String name = entry.getKey();
            Double value = entry.getValue();
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("measurement names must not be blank");
            }
            if (value == null) {
                throw new IllegalArgumentException("measurement '" + name + "' must not be null");
            }
            if (!Double.isFinite(value)) {
                throw new IllegalArgumentException("measurement '" + name + "' must be finite, got " + value);
            }
            sorted.put(name, value);
        }
        measurements = Collections.unmodifiableMap(sorted);
    }

    /**
     * Looks up a single measurement.
     *
     * @param name measurement name
     * @return the value, or empty when the sensor is absent
     */
    public OptionalDouble measurement(String name) {
        Double value = measurements.get(name);
        return value == null ? OptionalDouble.empty() : OptionalDouble.of(value);
    }

    /**
     * Looks up a required measurement.
     *
     * @param name measurement name
     * @return the value
     * @throws NoSuchElementException when the sensor is absent
     */
    public double requireMeasurement(String name) {
        Double value = measurements.get(name);
        if (value == null) {
            throw new NoSuchElementException("missing measurement '" + name + "' on device " + deviceId);
        }
        return value;
    }
}
