package com.chronostream.core.event;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.OptionalDouble;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SensorEventTest {

    @Test
    void sortsMeasurementsAndMakesThemImmutable() {
        Map<String, Double> source = new LinkedHashMap<>();
        source.put("vibration", 2.5);
        source.put("temp", 81.0);

        SensorEvent event = new SensorEvent("device-1", 1_000L, source);

        assertEquals(java.util.List.of("temp", "vibration"), java.util.List.copyOf(event.measurements().keySet()));
        source.put("humidity", 40.0);
        assertFalse(event.measurements().containsKey("humidity"));
        assertThrows(UnsupportedOperationException.class, () -> event.measurements().put("x", 1.0));
    }

    @Test
    void exposesOptionalAndRequiredMeasurements() {
        SensorEvent event = new SensorEvent("device-1", 1_000L, Map.of("temp", 80.5));

        assertEquals(OptionalDouble.of(80.5), event.measurement("temp"));
        assertEquals(OptionalDouble.empty(), event.measurement("missing"));
        assertEquals(80.5, event.requireMeasurement("temp"));
        assertThrows(NoSuchElementException.class, () -> event.requireMeasurement("missing"));
    }

    @Test
    void rejectsInvalidComponents() {
        assertThrows(IllegalArgumentException.class, () -> new SensorEvent(" ", 1L, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> new SensorEvent(null, 1L, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> new SensorEvent("d", -1L, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> new SensorEvent("d", 1L, null));
        assertThrows(IllegalArgumentException.class, () -> new SensorEvent("d", 1L, Map.of(" ", 1.0)));
        assertThrows(IllegalArgumentException.class, () -> new SensorEvent("d", 1L, Map.of("temp", Double.NaN)));
        assertThrows(IllegalArgumentException.class,
                () -> new SensorEvent("d", 1L, Map.of("temp", Double.POSITIVE_INFINITY)));
    }

    @Test
    void acceptsEmptyMeasurements() {
        SensorEvent event = new SensorEvent("d", 0L, Map.of());
        assertTrue(event.measurements().isEmpty());
    }
}
