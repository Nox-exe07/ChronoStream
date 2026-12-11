package com.chronostream.dsl;

import java.util.Objects;

/**
 * Source declaration of a pipeline.
 *
 * @param name source name; currently only {@code sensor_events} is supported
 * @param span source span
 */
public record SourceDecl(String name, SourceSpan span) {

    /**
     * Validates the declaration.
     */
    public SourceDecl {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("source name must not be blank");
        }
        Objects.requireNonNull(span, "span must not be null");
    }
}
