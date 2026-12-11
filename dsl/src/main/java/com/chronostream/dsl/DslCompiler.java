package com.chronostream.dsl;

import java.util.Objects;

/**
 * Entry point for parsing and validating ChronoStream pipeline documents.
 *
 * <p>The supported pipeline shape is:</p>
 * <pre>
 * pipeline name {
 *     source sensor_events
 *     description "optional"
 *     filter expression
 *     group by field, ...
 *     window tumbling 10s
 *     aggregate avg(temperature) as avg_temp, count() as samples
 *     emit where avg_temp &gt; 75
 *     sink log
 * }
 * </pre>
 *
 * <p>Clauses must appear in that order. Filter and emit expressions use
 * {@code and}, {@code or}, {@code not}, comparisons, arithmetic and the numeric
 * functions {@code abs, sqrt, log, log10, exp, round, floor, ceil, clamp, pow,
 * min, max}. Aggregations are {@code avg, min, max, sum, count, stddev}.</p>
 */
public final class DslCompiler {

    /**
     * Analyses a document and returns every diagnostic without throwing.
     *
     * @param source DSL source text
     * @return analysis result, including the program when there are no errors
     */
    public DslAnalysis analyze(String source) {
        Objects.requireNonNull(source, "source must not be null");
        return new Analyzer(source).analyze();
    }

    /**
     * Compiles a document, throwing when any error is present.
     *
     * @param source DSL source text
     * @return validated program
     * @throws DslException when the document contains one or more errors
     */
    public ChronoProgram compile(String source) {
        DslAnalysis analysis = analyze(source);
        if (analysis.hasErrors()) {
            throw new DslException(analysis.diagnostics());
        }
        return analysis.program().orElseThrow(
                () -> new IllegalStateException("analysis has no errors but produced no program"));
    }
}
