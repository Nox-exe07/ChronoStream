package com.chronostream.runtime;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.dsl.ChronoProgram;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static com.chronostream.runtime.RuntimeTestSupport.compile;
import static com.chronostream.runtime.RuntimeTestSupport.event;
import static com.chronostream.runtime.RuntimeTestSupport.jsonLines;
import static com.chronostream.runtime.RuntimeTestSupport.number;
import static com.chronostream.runtime.RuntimeTestSupport.run;
import static com.chronostream.runtime.RuntimeTestSupport.text;
import static com.chronostream.runtime.RuntimeTestSupport.value;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RuntimeEngineTest {

    @Test
    void computesGroupedTumblingWindowsAndEmitConditions() throws IOException {
        ChronoProgram program = compile("""
                pipeline temps {
                    source sensor_events
                    filter temperature >= 0
                    group by device_id
                    window tumbling 10s
                    aggregate avg(temperature) as avg_temp,
                              max(temperature) as peak,
                              count() as samples
                    emit where avg_temp >= 70
                    sink log
                }
                """);
        RuntimeTestSupport.Run result = run(program, RuntimeConfig.defaults(), List.of(
                event("sensor-1", 1_000, "temperature", 70),
                event("sensor-1", 2_000, "temperature", 80),
                event("sensor-1", 9_000, "temperature", 90),
                event("sensor-2", 3_000, "temperature", 60),
                event("sensor-1", 10_000, "temperature", 50),
                event("sensor-2", 11_000, "temperature", 100)));

        assertEquals(2, result.records().size());
        OutputRecord first = result.records().get(0);
        assertEquals("temps", first.pipeline());
        assertEquals(0, first.windowStartMillis());
        assertEquals(10_000, first.windowEndMillis());
        assertEquals(text("sensor-1"), value(first, "device_id"));
        assertEquals(number(80), value(first, "avg_temp"));
        assertEquals(number(90), value(first, "peak"));
        assertEquals(number(3), value(first, "samples"));

        OutputRecord second = result.records().get(1);
        assertEquals(10_000, second.windowStartMillis());
        assertEquals(20_000, second.windowEndMillis());
        assertEquals(text("sensor-2"), value(second, "device_id"));
        assertEquals(number(100), value(second, "avg_temp"));

        PipelineStats stats = result.pipeline("temps");
        assertEquals(6, stats.eventsReceived());
        assertEquals(0, stats.eventsFiltered());
        assertEquals(0, stats.eventsLate());
        assertEquals(4, stats.windowsClosed());
        assertEquals(2, stats.recordsEmitted());
    }

    @Test
    void rawPipelineFiltersAndEmitsOriginalEventFields() throws IOException {
        ChronoProgram program = compile("""
                pipeline raw {
                    source sensor_events
                    filter temperature > 50
                    emit where device_id == "sensor-1"
                    sink stdout
                }
                """);
        RuntimeTestSupport.Run result = run(program, RuntimeConfig.defaults(), List.of(
                event("sensor-1", 1_000, "temperature", 60),
                event("sensor-2", 2_000, "temperature", 60),
                event("sensor-1", 3_000, "temperature", 40)));

        assertEquals(1, result.records().size());
        OutputRecord record = result.records().get(0);
        assertEquals(1_000, record.windowStartMillis());
        assertEquals(1_000, record.windowEndMillis());
        assertEquals(List.of("device_id", "timestamp", "temperature"),
                record.fields().stream().map(OutputField::name).toList());
        assertEquals(text("sensor-1"), value(record, "device_id"));
        assertEquals(number(1_000), value(record, "timestamp"));
        assertEquals(number(60), value(record, "temperature"));

        PipelineStats stats = result.pipeline("raw");
        assertEquals(3, stats.eventsReceived());
        assertEquals(1, stats.eventsFiltered());
        assertEquals(0, stats.windowsClosed());
        assertEquals(1, stats.recordsEmitted());
    }

    @Test
    void dropsEventsAfterTheirWindowsClosed() throws IOException {
        ChronoProgram program = compile("""
                pipeline counts {
                    source sensor_events
                    window tumbling 10s
                    aggregate count() as n
                    sink log
                }
                """);
        RuntimeTestSupport.Run result = run(program, RuntimeConfig.defaults(), List.of(
                event("sensor-1", 20_000, "temperature", 1),
                event("sensor-1", 5_000, "temperature", 2)));

        assertEquals(1, result.records().size());
        assertEquals(20_000, result.records().get(0).windowStartMillis());
        assertEquals(number(1), value(result.records().get(0), "n"));
        assertEquals(1, result.pipeline("counts").eventsLate());
    }

    @Test
    void allowedLatenessKeepsWindowOpenForOutOfOrderEvent() throws IOException {
        ChronoProgram program = compile("""
                pipeline late {
                    source sensor_events
                    window tumbling 10s
                    aggregate avg(temperature) as avg_temp
                    sink log
                }
                """);
        RuntimeTestSupport.Run result = run(
                program,
                new RuntimeConfig(10_000, 10_000, 100_000),
                List.of(
                        event("sensor-1", 15_000, "temperature", 10),
                        event("sensor-1", 25_000, "temperature", 5),
                        event("sensor-1", 12_000, "temperature", 30)));

        assertEquals(2, result.records().size());
        assertEquals(number(20), value(result.records().get(0), "avg_temp"));
        assertEquals(number(5), value(result.records().get(1), "avg_temp"));
        assertEquals(0, result.pipeline("late").eventsLate());
    }

    @Test
    void zeroLatenessDropsEventThatAllowedLatenessWouldKeep() throws IOException {
        ChronoProgram program = compile("""
                pipeline late {
                    source sensor_events
                    window tumbling 10s
                    aggregate avg(temperature) as avg_temp
                    sink log
                }
                """);
        RuntimeTestSupport.Run result = run(program, RuntimeConfig.defaults(), List.of(
                event("sensor-1", 15_000, "temperature", 10),
                event("sensor-1", 25_000, "temperature", 5),
                event("sensor-1", 12_000, "temperature", 30)));

        assertEquals(2, result.records().size());
        assertEquals(number(10), value(result.records().get(0), "avg_temp"));
        assertEquals(number(5), value(result.records().get(1), "avg_temp"));
        assertEquals(1, result.pipeline("late").eventsLate());
    }

    @Test
    void emitsEverySlidingWindowContainingEvent() throws IOException {
        ChronoProgram program = compile("""
                pipeline sliding_counts {
                    source sensor_events
                    window sliding 30s every 10s
                    aggregate count() as n
                    sink log
                }
                """);
        RuntimeTestSupport.Run result = run(program, RuntimeConfig.defaults(),
                List.of(event("sensor-1", 10_000, "temperature", 1)));

        assertEquals(3, result.records().size());
        assertEquals(List.of(-10_000L, 0L, 10_000L),
                result.records().stream().map(OutputRecord::windowStartMillis).toList());
        for (OutputRecord record : result.records()) {
            assertEquals(number(1), value(record, "n"));
        }
        assertEquals(3, result.pipeline("sliding_counts").windowsClosed());
    }

    @Test
    void emitConditionCanSuppressClosedWindows() throws IOException {
        ChronoProgram program = compile("""
                pipeline quiet {
                    source sensor_events
                    window tumbling 10s
                    aggregate avg(temperature) as avg_temp
                    emit where avg_temp > 100
                    sink log
                }
                """);
        RuntimeTestSupport.Run result = run(program, RuntimeConfig.defaults(),
                List.of(event("sensor-1", 1_000, "temperature", 50)));

        assertTrue(result.records().isEmpty());
        assertEquals(1, result.pipeline("quiet").windowsClosed());
        assertEquals(0, result.pipeline("quiet").recordsEmitted());
    }

    @Test
    void countsOnlyNonNullArguments() throws IOException {
        ChronoProgram program = compile("""
                pipeline coefficient {
                    source sensor_events
                    window tumbling 10s
                    aggregate count(temperature) as samples
                    sink log
                }
                """);
        RuntimeTestSupport.Run result = run(program, RuntimeConfig.defaults(), List.of(
                event("sensor-1", 1_000, "temperature", 50),
                event("sensor-1", 2_000, "humidity", 30)));

        assertEquals(number(1), value(result.records().get(0), "samples"));
    }

    @Test
    void executesMultiplePipelinesInDeclarationOrder() throws IOException {
        ChronoProgram program = compile("""
                pipeline aggregate_first {
                    source sensor_events
                    window tumbling 10s
                    aggregate count() as n
                    sink log
                }
                pipeline raw_second {
                    source sensor_events
                    sink stdout
                }
                """);
        RuntimeTestSupport.Run result = run(program, RuntimeConfig.defaults(),
                List.of(event("sensor-1", 1_000, "temperature", 50)));

        assertEquals(List.of("raw_second", "aggregate_first"),
                result.records().stream().map(OutputRecord::pipeline).toList());
        assertEquals(1, result.report().stats().eventsReceived());
        assertEquals(2, result.report().stats().recordsEmitted());
    }

    @Test
    void repeatedRunsProduceIdenticalBytesAndDigest() throws IOException {
        ChronoProgram program = compile("""
                pipeline deterministic {
                    source sensor_events
                    group by device_id
                    window sliding 30s every 5s
                    aggregate avg(temperature) as avg_temp, count() as n
                    emit where n > 0
                    sink log
                }
                """);
        List<SensorEvent> events = List.of(
                event("sensor-1", 1_000, "temperature", 10),
                event("sensor-2", 2_000, "temperature", 20),
                event("sensor-1", 15_000, "temperature", 30),
                event("sensor-2", 4_000, "temperature", 40));

        RuntimeTestSupport.Run first = run(program, RuntimeConfig.defaults(), events);
        RuntimeTestSupport.Run second = run(program, RuntimeConfig.defaults(), events);

        assertEquals(first.report().outputSha256(), second.report().outputSha256());
        assertEquals(jsonLines(first.records()), jsonLines(second.records()));
        assertEquals(64, first.report().outputSha256().length());
    }

    @Test
    void emptyOutputHasDigestOfEmptyStream() throws IOException {
        ChronoProgram program = compile("""
                pipeline empty {
                    source sensor_events
                    filter temperature > 1000
                    sink log
                }
                """);
        RuntimeTestSupport.Run result = run(program, RuntimeConfig.defaults(),
                List.of(event("sensor-1", 1_000, "temperature", 1)));

        assertTrue(result.records().isEmpty());
        assertEquals("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                result.report().outputSha256());
    }

    @Test
    void sinkFailuresPropagate() throws IOException {
        ChronoProgram program = compile("""
                pipeline broken {
                    source sensor_events
                    sink log
                }
                """);
        ResultSink failing = record -> {
            throw new IOException("boom");
        };
        try (RuntimeEngine engine = RuntimeEngine.create(
                program, RuntimeConfig.defaults(), pipeline -> failing)) {
            IOException error = assertThrows(IOException.class,
                    () -> engine.accept(event("sensor-1", 1_000, "temperature", 1)));
            assertEquals("boom", error.getMessage());
        }
    }

    @Test
    void enforcesOpenWindowLimit() throws IOException {
        ChronoProgram program = compile("""
                pipeline limited {
                    source sensor_events
                    window sliding 30s every 10s
                    aggregate count() as n
                    sink log
                }
                """);
        try (RuntimeEngine engine = RuntimeEngine.create(
                program,
                new RuntimeConfig(0, 10_000, 2),
                RuntimeSinks.collecting(new CollectingSink()))) {
            assertThrows(PipelineExecutionException.class,
                    () -> engine.accept(event("sensor-1", 10_000, "temperature", 1)));
        }
    }

    @Test
    void engineCannotBeUsedAfterClose() throws IOException {
        ChronoProgram program = compile("""
                pipeline p {
                    source sensor_events
                    sink log
                }
                """);
        RuntimeEngine engine = RuntimeEngine.create(
                program, RuntimeConfig.defaults(), RuntimeSinks.collecting(new CollectingSink()));
        engine.close();
        assertThrows(IllegalStateException.class,
                () -> engine.accept(event("sensor-1", 1_000, "temperature", 1)));
        assertTrue(engine.stats().pipelines().get(0).eventsReceived() == 0);
    }

    @Test
    void rawEventWithNoMeasurementsEmitsReservedFields() throws IOException {
        ChronoProgram program = compile("""
                pipeline bare {
                    source sensor_events
                    sink log
                }
                """);
        RuntimeTestSupport.Run result = run(program, RuntimeConfig.defaults(),
                List.of(new SensorEvent("sensor-1", 1_000, Map.of())));

        assertEquals(List.of("device_id", "timestamp"),
                result.records().get(0).fields().stream().map(OutputField::name).toList());
    }

    @Test
    void reservedMeasurementNamesFailExplicitly() {
        ChronoProgram program = compile("""
                pipeline reserved {
                    source sensor_events
                    sink log
                }
                """);
        assertThrows(PipelineExecutionException.class, () -> run(
                program,
                RuntimeConfig.defaults(),
                List.of(new SensorEvent("sensor-1", 1_000, Map.of("device_id", 1.0)))));
    }
}
