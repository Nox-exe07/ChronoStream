package com.chronostream.dsl;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Validated pipeline declaration.
 *
 * <p>The compiler guarantees that a pipeline either has no aggregation and no
 * window/group clause, or has at least one aggregation and a window. Grouping is
 * optional for aggregated pipelines.</p>
 *
 * @param name          unique pipeline name
 * @param span          source span
 * @param source        event source
 * @param description   optional human-readable description
 * @param filter        optional pre-aggregation filter
 * @param groupBy       ordered group key fields
 * @param window        optional event-time window
 * @param aggregations  ordered aggregations
 * @param emitCondition optional post-aggregation condition
 * @param sink          output destination
 */
public record Pipeline(
        String name,
        SourceSpan span,
        SourceDecl source,
        Optional<String> description,
        Optional<Expression> filter,
        List<Expression.Field> groupBy,
        Optional<WindowSpec> window,
        List<Aggregation> aggregations,
        Optional<Expression> emitCondition,
        SinkSpec sink) {

    /**
     * Validates and copies the pipeline.
     */
    public Pipeline {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("name must not be blank");
        }
        Objects.requireNonNull(span, "span must not be null");
        Objects.requireNonNull(source, "source must not be null");
        Objects.requireNonNull(description, "description must not be null");
        Objects.requireNonNull(filter, "filter must not be null");
        Objects.requireNonNull(groupBy, "groupBy must not be null");
        Objects.requireNonNull(window, "window must not be null");
        Objects.requireNonNull(aggregations, "aggregations must not be null");
        Objects.requireNonNull(emitCondition, "emitCondition must not be null");
        Objects.requireNonNull(sink, "sink must not be null");
        groupBy = List.copyOf(groupBy);
        aggregations = List.copyOf(aggregations);
    }

    /**
     * Returns whether this pipeline computes aggregations.
     *
     * @return {@code true} when at least one aggregation is present
     */
    public boolean isAggregated() {
        return !aggregations.isEmpty();
    }

    /**
     * Returns output column names in declaration order: group keys first, then
     * aggregate aliases. Raw pipelines have no statically known output columns.
     *
     * @return immutable output name list
     */
    public List<String> outputFieldNames() {
        if (!isAggregated()) {
            return List.of();
        }
        List<String> names = new ArrayList<>(groupBy.size() + aggregations.size());
        for (Expression.Field field : groupBy) {
            names.add(field.name());
        }
        for (Aggregation aggregation : aggregations) {
            names.add(aggregation.alias());
        }
        return List.copyOf(names);
    }
}
