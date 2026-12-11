package com.chronostream.dsl;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Immutable, validated collection of pipelines.
 *
 * @param pipelines ordered pipeline declarations
 * @param source    original DSL source
 */
public record ChronoProgram(List<Pipeline> pipelines, String source) {

    /**
     * Validates and copies the program.
     */
    public ChronoProgram {
        Objects.requireNonNull(pipelines, "pipelines must not be null");
        if (pipelines.isEmpty()) {
            throw new IllegalArgumentException("pipelines must not be empty");
        }
        Objects.requireNonNull(source, "source must not be null");
        pipelines = List.copyOf(pipelines);
    }

    /**
     * Looks up a pipeline by exact name.
     *
     * @param name pipeline name
     * @return the pipeline when present
     */
    public Optional<Pipeline> pipeline(String name) {
        for (Pipeline pipeline : pipelines) {
            if (pipeline.name().equals(name)) {
                return Optional.of(pipeline);
            }
        }
        return Optional.empty();
    }

    /**
     * Returns pipelines keyed by name in declaration order.
     *
     * @return immutable insertion-ordered map
     */
    public Map<String, Pipeline> byName() {
        Map<String, Pipeline> map = new LinkedHashMap<>();
        for (Pipeline pipeline : pipelines) {
            map.put(pipeline.name(), pipeline);
        }
        return Collections.unmodifiableMap(map);
    }
}
