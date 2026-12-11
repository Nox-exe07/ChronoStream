package com.chronostream.dsl;

import org.junit.jupiter.api.Test;

import java.util.List;

import static com.chronostream.dsl.DiagnosticCodes.AGGREGATE_WITHOUT_WINDOW;
import static com.chronostream.dsl.DiagnosticCodes.ALIAS_CONFLICTS_WITH_GROUP;
import static com.chronostream.dsl.DiagnosticCodes.DESCRIPTION_TOO_LONG;
import static com.chronostream.dsl.DiagnosticCodes.DUPLICATE_ALIAS;
import static com.chronostream.dsl.DiagnosticCodes.DUPLICATE_GROUP_FIELD;
import static com.chronostream.dsl.DiagnosticCodes.DUPLICATE_PIPELINE;
import static com.chronostream.dsl.DiagnosticCodes.DURATION_OVERFLOW;
import static com.chronostream.dsl.DiagnosticCodes.EMPTY_DESCRIPTION;
import static com.chronostream.dsl.DiagnosticCodes.EMPTY_PROGRAM;
import static com.chronostream.dsl.DiagnosticCodes.EMPTY_SINK_PATH;
import static com.chronostream.dsl.DiagnosticCodes.GROUP_WITHOUT_AGGREGATE;
import static com.chronostream.dsl.DiagnosticCodes.INVALID_ARGUMENT_COUNT;
import static com.chronostream.dsl.DiagnosticCodes.INVALID_ESCAPE;
import static com.chronostream.dsl.DiagnosticCodes.INVALID_NUMBER;
import static com.chronostream.dsl.DiagnosticCodes.NON_POSITIVE_DURATION;
import static com.chronostream.dsl.DiagnosticCodes.RESERVED_ALIAS;
import static com.chronostream.dsl.DiagnosticCodes.SINK_PATH_TOO_LONG;
import static com.chronostream.dsl.DiagnosticCodes.SLIDE_EQUALS_WINDOW;
import static com.chronostream.dsl.DiagnosticCodes.SLIDE_EXCEEDS_WINDOW;
import static com.chronostream.dsl.DiagnosticCodes.SYNTAX;
import static com.chronostream.dsl.DiagnosticCodes.TYPE_MISMATCH;
import static com.chronostream.dsl.DiagnosticCodes.UNKNOWN_OUTPUT_FIELD;
import static com.chronostream.dsl.DiagnosticCodes.UNKNOWN_SOURCE;
import static com.chronostream.dsl.DiagnosticCodes.WINDOW_WITHOUT_AGGREGATE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DslCompilerTest {

    private static final DslCompiler COMPILER = new DslCompiler();

    @Test
    void compilesFullPipeline() {
        ChronoProgram program = compile("""
                // Alert when average temperature is high.
                pipeline high_temp_alerts {
                    source sensor_events
                    description "Alert when average temperature stays high"
                    filter temperature > 60 and device_id != "sensor-07"
                    group by device_id
                    window tumbling 10s
                    aggregate avg(temperature) as avg_temp,
                              max(temperature) as peak_temp,
                              count() as samples
                    emit where avg_temp > 75 and samples >= 3
                    sink log
                }
                """);

        assertEquals(1, program.pipelines().size());
        Pipeline pipeline = program.pipelines().get(0);
        assertEquals("high_temp_alerts", pipeline.name());
        assertEquals("sensor_events", pipeline.source().name());
        assertEquals("Alert when average temperature stays high",
                pipeline.description().orElseThrow());
        assertEquals(ValueType.BOOLEAN, pipeline.filter().orElseThrow().type());
        assertInstanceOf(Expression.Binary.class, pipeline.filter().orElseThrow());
        assertEquals(1, pipeline.groupBy().size());
        assertEquals("device_id", pipeline.groupBy().get(0).name());
        assertEquals(ValueType.STRING, pipeline.groupBy().get(0).type());
        assertTrue(pipeline.isAggregated());

        WindowSpec window = pipeline.window().orElseThrow();
        assertInstanceOf(WindowSpec.Tumbling.class, window);
        assertEquals(10_000, window.sizeMillis());

        assertEquals(3, pipeline.aggregations().size());
        Aggregation average = pipeline.aggregations().get(0);
        assertEquals("avg_temp", average.alias());
        assertEquals(AggregateFunction.AVG, average.function());
        assertEquals(ValueType.NUMBER, average.type());
        assertEquals("temperature",
                ((Expression.Field) average.argument().orElseThrow()).name());
        assertTrue(pipeline.aggregations().get(2).argument().isEmpty());

        assertEquals(ValueType.BOOLEAN, pipeline.emitCondition().orElseThrow().type());
        assertInstanceOf(SinkSpec.Log.class, pipeline.sink());
        assertEquals(List.of("device_id", "avg_temp", "peak_temp", "samples"),
                pipeline.outputFieldNames());
        assertTrue(program.pipeline("high_temp_alerts").isPresent());
        assertTrue(program.pipeline("missing").isEmpty());
        assertEquals(List.of("high_temp_alerts"), List.copyOf(program.byName().keySet()));
    }

    @Test
    void compilesMinimalPipeline() {
        String source = "pipeline minimal { source sensor_events sink stdout }";
        ChronoProgram program = compile(source);
        Pipeline pipeline = program.pipelines().get(0);
        assertEquals(source, program.source());
        assertEquals("minimal", pipeline.name());
        assertTrue(pipeline.description().isEmpty());
        assertTrue(pipeline.filter().isEmpty());
        assertTrue(pipeline.groupBy().isEmpty());
        assertTrue(pipeline.window().isEmpty());
        assertTrue(pipeline.aggregations().isEmpty());
        assertTrue(pipeline.emitCondition().isEmpty());
        assertFalse(pipeline.isAggregated());
        assertTrue(pipeline.outputFieldNames().isEmpty());
        assertInstanceOf(SinkSpec.Stdout.class, pipeline.sink());
    }

    @Test
    void compilesMultiplePipelinesInOrder() {
        ChronoProgram program = compile("""
                pipeline a { source sensor_events sink log }
                pipeline b { source sensor_events sink file("out.ndjson") }
                """);
        assertEquals(2, program.pipelines().size());
        assertEquals(List.of("a", "b"), List.copyOf(program.byName().keySet()));
        SinkSpec.File file = assertInstanceOf(
                SinkSpec.File.class, program.pipeline("b").orElseThrow().sink());
        assertEquals("out.ndjson", file.path());
    }

    @Test
    void compilesSlidingWindow() {
        Pipeline pipeline = compile("""
                pipeline p {
                    source sensor_events
                    window sliding 30s every 5s
                    aggregate count() as n
                    sink stdout
                }
                """).pipelines().get(0);
        WindowSpec window = pipeline.window().orElseThrow();
        assertInstanceOf(WindowSpec.Sliding.class, window);
        assertEquals(30_000, window.sizeMillis());
        assertEquals(5_000, ((WindowSpec.Sliding) window).slideMillis());
        assertEquals(List.of("n"), pipeline.outputFieldNames());
    }

    @Test
    void compilesScalarFunctionsAndOperatorAliases() {
        Pipeline pipeline = compile("""
                pipeline p {
                    source sensor_events
                    filter abs(temperature - 20) > 5
                        && (vibration < pow(2, 3) || !(device_id = "sensor-1"))
                    sink log
                }
                """).pipelines().get(0);
        Expression.Binary root = assertInstanceOf(
                Expression.Binary.class, pipeline.filter().orElseThrow());
        assertEquals(BinaryOperator.AND, root.operator());
        assertEquals(ValueType.BOOLEAN, root.type());
    }

    @Test
    void keywordsAreCaseInsensitiveButNamesAreNot() {
        Pipeline pipeline = compile("""
                PIPELINE Temp
                {
                    SOURCE sensor_events
                    DESCRIPTION "ok"
                    FILTER Temperature > 1
                    SINK LOG
                }
                """).pipelines().get(0);
        assertEquals("Temp", pipeline.name());
        assertEquals("ok", pipeline.description().orElseThrow());
        assertInstanceOf(SinkSpec.Log.class, pipeline.sink());
        Expression.Binary filter = assertInstanceOf(
                Expression.Binary.class, pipeline.filter().orElseThrow());
        assertEquals(ValueType.NUMBER, filter.left().type());
    }

    @Test
    void decodesStringEscapes() {
        Pipeline pipeline = compile("""
                pipeline p {
                    source sensor_events
                    description "sensor-\\u0041\\n\\"x\\""
                    filter device_id == "sensor-\\u0041"
                    sink file("out\\\\alerts.ndjson")
                }
                """).pipelines().get(0);
        assertEquals("sensor-A\n\"x\"", pipeline.description().orElseThrow());
        Expression.Binary filter = assertInstanceOf(
                Expression.Binary.class, pipeline.filter().orElseThrow());
        assertEquals(BinaryOperator.EQ, filter.operator());
        assertEquals("sensor-A", ((Expression.StringLiteral) filter.right()).value());
        assertEquals("out\\alerts.ndjson",
                ((SinkSpec.File) pipeline.sink()).path());
    }

    @Test
    void supportsComments() {
        Pipeline pipeline = compile("""
                // leading comment
                pipeline p {
                    /* block comment */
                    source sensor_events // trailing comment
                    sink log
                }
                """).pipelines().get(0);
        assertEquals("p", pipeline.name());
    }

    @Test
    void compilesRawPipelineWithEmitCondition() {
        Pipeline pipeline = compile("""
                pipeline p {
                    source sensor_events
                    filter temperature >= 0
                    emit where device_id != "ignore" and timestamp > 0
                    sink stdout
                }
                """).pipelines().get(0);
        assertEquals(ValueType.BOOLEAN, pipeline.emitCondition().orElseThrow().type());
        assertFalse(pipeline.isAggregated());
    }

    @Test
    void compilesAggregateWithoutGroup() {
        Pipeline pipeline = compile("""
                pipeline p {
                    source sensor_events
                    window tumbling 1s
                    aggregate count() as n
                    emit where n > 0
                    sink log
                }
                """).pipelines().get(0);
        assertEquals(List.of("n"), pipeline.outputFieldNames());
    }

    @Test
    void compilesEveryAggregateFunction() {
        Pipeline pipeline = compile("""
                pipeline p {
                    source sensor_events
                    window tumbling 1s
                    aggregate avg(temperature) as a,
                              min(temperature) as lo,
                              max(temperature) as hi,
                              sum(temperature) as s,
                              count() as c,
                              count(temperature) as c2,
                              stddev(temperature) as sd
                    sink log
                }
                """).pipelines().get(0);
        assertEquals(7, pipeline.aggregations().size());
        assertEquals(List.of("a", "lo", "hi", "s", "c", "c2", "sd"),
                pipeline.outputFieldNames());
    }

    @Test
    void compilesEveryScalarFunction() {
        String expression = "abs(temperature) + sqrt(temperature) + log(temperature)"
                + " + log10(temperature) + exp(temperature) + round(temperature)"
                + " + floor(temperature) + ceil(temperature) + clamp(temperature, 0, 100)"
                + " + pow(temperature, 2) + min(temperature, 1) + max(temperature, 1) > 0";
        Pipeline pipeline = compile("pipeline p { source sensor_events filter "
                + expression + " sink log }").pipelines().get(0);
        assertInstanceOf(Expression.Binary.class, pipeline.filter().orElseThrow());
    }

    @Test
    void preservesGroupFieldOrderAndTypes() {
        Pipeline pipeline = compile("""
                pipeline p {
                    source sensor_events
                    group by device_id, temperature
                    window tumbling 1s
                    aggregate count() as n
                    sink log
                }
                """).pipelines().get(0);
        assertEquals(List.of("device_id", "temperature", "n"), pipeline.outputFieldNames());
        assertEquals(ValueType.STRING, pipeline.groupBy().get(0).type());
        assertEquals(ValueType.NUMBER, pipeline.groupBy().get(1).type());
    }

    @Test
    void parsesEveryDurationUnit() {
        assertEquals(500, windowMillis("500ms"));
        assertEquals(2_000, windowMillis("2s"));
        assertEquals(120_000, windowMillis("2m"));
        assertEquals(3_600_000, windowMillis("1h"));
    }

    @Test
    void returnsWarningsWithoutFailingCompilation() {
        String source = """
                pipeline p {
                    source sensor_events
                    description ""
                    window sliding 5s every 5s
                    aggregate count() as n
                    sink log
                }
                """;
        DslAnalysis analysis = COMPILER.analyze(source);
        assertFalse(analysis.hasErrors());
        assertTrue(analysis.program().isPresent());
        List<String> codes = analysis.diagnostics().stream().map(Diagnostic::code).toList();
        assertTrue(codes.contains(EMPTY_DESCRIPTION));
        assertTrue(codes.contains(SLIDE_EQUALS_WINDOW));
        assertNotNull(COMPILER.compile(source));
    }

    @Test
    void rejectsEmptyProgram() {
        DslAnalysis analysis = COMPILER.analyze("");
        assertTrue(analysis.hasErrors());
        assertTrue(analysis.program().isEmpty());
        assertEquals(List.of(EMPTY_PROGRAM), diagnosticCodes(analysis));
    }

    @Test
    void rejectsSyntaxErrors() {
        assertDiagnostic("pipeline p { source sensor_events }", SYNTAX);
    }

    @Test
    void rejectsUnknownSource() {
        assertDiagnostic("""
                pipeline p {
                    source kafka
                    sink log
                }
                """, UNKNOWN_SOURCE);
    }

    @Test
    void sourceNamesAreCaseSensitive() {
        assertDiagnostic("""
                pipeline p {
                    source Sensor_Events
                    sink log
                }
                """, UNKNOWN_SOURCE);
    }

    @Test
    void rejectsDuplicatePipelineNames() {
        assertDiagnostic("""
                pipeline p { source sensor_events sink log }
                pipeline p { source sensor_events sink log }
                """, DUPLICATE_PIPELINE);
    }

    @Test
    void rejectsAggregateWithoutWindow() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    aggregate avg(temperature) as a
                    sink log
                }
                """, AGGREGATE_WITHOUT_WINDOW);
    }

    @Test
    void rejectsWindowWithoutAggregate() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    window tumbling 5s
                    sink log
                }
                """, WINDOW_WITHOUT_AGGREGATE);
    }

    @Test
    void rejectsGroupWithoutAggregate() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    group by device_id
                    sink log
                }
                """, GROUP_WITHOUT_AGGREGATE);
    }

    @Test
    void rejectsDuplicateAggregateAlias() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    window tumbling 1s
                    aggregate avg(temperature) as a, max(temperature) as a
                    sink log
                }
                """, DUPLICATE_ALIAS);
    }

    @Test
    void rejectsAliasConflictingWithGroupField() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    group by temperature
                    window tumbling 1s
                    aggregate avg(vibration) as temperature
                    sink log
                }
                """, ALIAS_CONFLICTS_WITH_GROUP);
    }

    @Test
    void rejectsReservedAlias() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    window tumbling 1s
                    aggregate avg(temperature) as timestamp
                    sink log
                }
                """, RESERVED_ALIAS);
    }

    @Test
    void rejectsUnknownOutputFieldInEmitCondition() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    group by device_id
                    window tumbling 1s
                    aggregate avg(temperature) as avg_temp
                    emit where vibration > 1
                    sink log
                }
                """, UNKNOWN_OUTPUT_FIELD);
    }

    @Test
    void rejectsNonBooleanFilter() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    filter temperature
                    sink log
                }
                """, TYPE_MISMATCH);
    }

    @Test
    void rejectsOrderingComparisonBetweenStringAndNumber() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    filter device_id > 3
                    sink log
                }
                """, TYPE_MISMATCH);
    }

    @Test
    void rejectsWrongScalarArgumentCount() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    filter abs(temperature, 2) > 0
                    sink log
                }
                """, INVALID_ARGUMENT_COUNT);
    }

    @Test
    void rejectsNonNumericScalarArgument() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    filter abs(device_id) > 0
                    sink log
                }
                """, TYPE_MISMATCH);
    }

    @Test
    void rejectsNonBooleanEmitCondition() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    window tumbling 1s
                    aggregate avg(temperature) as avg_temp
                    emit where avg_temp
                    sink log
                }
                """, TYPE_MISMATCH);
    }

    @Test
    void rejectsZeroDuration() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    window tumbling 0s
                    aggregate count() as n
                    sink log
                }
                """, NON_POSITIVE_DURATION);
    }

    @Test
    void rejectsOverflowingDuration() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    window tumbling 999999999999999999999h
                    aggregate count() as n
                    sink log
                }
                """, DURATION_OVERFLOW);
    }

    @Test
    void rejectsSlideLargerThanWindow() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    window sliding 5s every 10s
                    aggregate count() as n
                    sink log
                }
                """, SLIDE_EXCEEDS_WINDOW);
    }

    @Test
    void rejectsDuplicateGroupField() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    group by device_id, device_id
                    window tumbling 1s
                    aggregate count() as n
                    sink log
                }
                """, DUPLICATE_GROUP_FIELD);
    }

    @Test
    void rejectsEmptySinkPath() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    sink file("")
                }
                """, EMPTY_SINK_PATH);
    }

    @Test
    void rejectsOverlongSinkPath() {
        String path = "a".repeat(4_097);
        assertDiagnostic("pipeline p { source sensor_events sink file(\"" + path + "\") }",
                SINK_PATH_TOO_LONG);
    }

    @Test
    void rejectsNonFiniteNumber() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    filter temperature > 1e999
                    sink log
                }
                """, INVALID_NUMBER);
    }

    @Test
    void rejectsUnsupportedEscape() {
        assertDiagnostic("""
                pipeline p {
                    source sensor_events
                    description "bad\\q"
                    sink log
                }
                """, INVALID_ESCAPE);
    }

    @Test
    void warnsForOverlongDescription() {
        String source = "pipeline p { source sensor_events description \""
                + "a".repeat(281) + "\" sink log }";
        DslAnalysis analysis = COMPILER.analyze(source);
        assertFalse(analysis.hasErrors());
        assertTrue(diagnosticCodes(analysis).contains(DESCRIPTION_TOO_LONG));
    }

    @Test
    void reportsSourceNameSpan() {
        DslAnalysis analysis = COMPILER.analyze("pipeline p {\n  source nope\n  sink log\n}");
        Diagnostic diagnostic = analysis.diagnostics().stream()
                .filter(candidate -> candidate.code().equals(UNKNOWN_SOURCE))
                .findFirst()
                .orElseThrow();
        assertEquals(2, diagnostic.span().start().line());
        assertEquals(10, diagnostic.span().start().column());
    }

    @Test
    void compileThrowsWithDiagnostics() {
        DslException exception = assertThrows(DslException.class, () -> compile("""
                pipeline p {
                    source kafka
                    sink log
                }
                """));
        assertEquals(1, exception.diagnostics().stream().filter(Diagnostic::isError).count());
        assertEquals(UNKNOWN_SOURCE, exception.diagnostics().get(0).code());
    }

    @Test
    void rejectsNullSource() {
        assertThrows(NullPointerException.class, () -> COMPILER.compile(null));
        assertThrows(NullPointerException.class, () -> COMPILER.analyze(null));
    }

    private static ChronoProgram compile(String source) {
        return COMPILER.compile(source);
    }

    private static List<String> diagnosticCodes(DslAnalysis analysis) {
        return analysis.diagnostics().stream().map(Diagnostic::code).toList();
    }

    private static void assertDiagnostic(String source, String expectedCode) {
        List<String> codes = diagnosticCodes(COMPILER.analyze(source));
        assertTrue(codes.contains(expectedCode),
                () -> "expected " + expectedCode + " in " + codes);
    }

    private static long windowMillis(String duration) {
        Pipeline pipeline = compile("pipeline p { source sensor_events window tumbling "
                + duration + " aggregate count() as n sink log }").pipelines().get(0);
        return pipeline.window().orElseThrow().sizeMillis();
    }
}
