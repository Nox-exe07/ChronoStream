package com.chronostream.dsl;

import java.util.Objects;
import java.util.Optional;

/**
 * Named aggregation over a window.
 *
 * @param alias    output column name
 * @param function aggregation function
 * @param argument optional numeric argument
 * @param type     output type, always {@link ValueType#NUMBER}
 * @param span     source span
 */
public record Aggregation(
        String alias,
        AggregateFunction function,
        Optional<Expression> argument,
        ValueType type,
        SourceSpan span) {

    /**
     * Validates the aggregation.
     */
    public Aggregation {
        if (alias == null || alias.isBlank()) {
            throw new IllegalArgumentException("alias must not be blank");
        }
        Objects.requireNonNull(function, "function must not be null");
        Objects.requireNonNull(argument, "argument must not be null");
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(span, "span must not be null");
    }
}
