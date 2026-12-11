package com.chronostream.runtime;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Deterministic result emitted by one pipeline.
 *
 * <p>Raw pipelines use the event timestamp for both window bounds. Windowed
 * pipelines use the half-open event-time range {@code [windowStart, windowEnd)}.</p>
 *
 * @param pipeline         non-blank pipeline name
 * @param windowStartMillis inclusive window start
 * @param windowEndMillis   exclusive window end
 * @param fields           ordered output fields
 */
public record OutputRecord(
        String pipeline,
        long windowStartMillis,
        long windowEndMillis,
        List<OutputField> fields) {

    /**
     * Validates and copies the record.
     */
    public OutputRecord {
        if (pipeline == null || pipeline.isBlank()) {
            throw new IllegalArgumentException("pipeline must not be blank");
        }
        if (windowEndMillis < windowStartMillis) {
            throw new IllegalArgumentException(
                    "windowEndMillis must be >= windowStartMillis, got "
                            + windowStartMillis + " and " + windowEndMillis);
        }
        Objects.requireNonNull(fields, "fields must not be null");
        fields = List.copyOf(fields);
        Set<String> names = new HashSet<>();
        for (OutputField field : fields) {
            Objects.requireNonNull(field, "fields must not contain null");
            if (!names.add(field.name())) {
                throw new IllegalArgumentException("duplicate output field '" + field.name() + "'");
            }
        }
    }

    /**
     * Serializes this record as one deterministic NDJSON line without a newline.
     *
     * @return JSON object
     */
    public String toJsonLine() {
        StringBuilder json = new StringBuilder(128);
        json.append("{\"pipeline\":").append(RuntimeValue.jsonString(pipeline));
        json.append(",\"windowStart\":").append(windowStartMillis);
        json.append(",\"windowEnd\":").append(windowEndMillis);
        json.append(",\"values\":{");
        for (int i = 0; i < fields.size(); i++) {
            if (i > 0) {
                json.append(',');
            }
            json.append(fields.get(i).toJsonMember());
        }
        return json.append("}}").toString();
    }
}
