package com.chronostream.runtime;

import com.chronostream.core.event.SensorEvent;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Builds the field namespace exposed to event-scope expressions.
 */
final class EventContext {

    static final String DEVICE_ID = "device_id";
    static final String TIMESTAMP = "timestamp";

    private EventContext() {
    }

    static Map<String, RuntimeValue> values(SensorEvent event) {
        Map<String, RuntimeValue> values = new LinkedHashMap<>();
        values.put(DEVICE_ID, new RuntimeValue.Text(event.deviceId()));
        values.put(TIMESTAMP, new RuntimeValue.Number(event.timestampMillis()));
        for (Map.Entry<String, Double> measurement : event.measurements().entrySet()) {
            if (isReserved(measurement.getKey())) {
                throw new PipelineExecutionException(
                        "measurement name '" + measurement.getKey() + "' is reserved");
            }
            values.put(measurement.getKey(), new RuntimeValue.Number(measurement.getValue()));
        }
        return Collections.unmodifiableMap(values);
    }

    static List<OutputField> rawFields(SensorEvent event) {
        List<OutputField> fields = new ArrayList<>(event.measurements().size() + 2);
        fields.add(new OutputField(DEVICE_ID, new RuntimeValue.Text(event.deviceId())));
        fields.add(new OutputField(TIMESTAMP, new RuntimeValue.Number(event.timestampMillis())));
        for (Map.Entry<String, Double> measurement : event.measurements().entrySet()) {
            if (!isReserved(measurement.getKey())) {
                fields.add(new OutputField(
                        measurement.getKey(),
                        new RuntimeValue.Number(measurement.getValue())));
            }
        }
        return List.copyOf(fields);
    }

    private static boolean isReserved(String name) {
        return DEVICE_ID.equals(name) || TIMESTAMP.equals(name);
    }
}
