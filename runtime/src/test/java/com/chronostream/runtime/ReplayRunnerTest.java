package com.chronostream.runtime;

import com.chronostream.dsl.ChronoProgram;
import com.chronostream.log.SegmentedLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static com.chronostream.runtime.RuntimeTestSupport.compile;
import static com.chronostream.runtime.RuntimeTestSupport.event;
import static com.chronostream.runtime.RuntimeTestSupport.number;
import static com.chronostream.runtime.RuntimeTestSupport.value;
import static org.junit.jupiter.api.Assertions.assertEquals;

class ReplayRunnerTest {

    @TempDir
    Path tempDir;

    @Test
    void replaysAnEventTimeRangeInAppendOrder() throws IOException {
        Path directory = tempDir.resolve("log");
        ChronoProgram program = compile("""
                pipeline counts {
                    source sensor_events
                    window tumbling 10s
                    aggregate count() as n
                    sink log
                }
                """);
        try (SegmentedLog log = SegmentedLog.open(directory)) {
            log.append(event("sensor-1", 1_000, "temperature", 1));
            log.append(event("sensor-1", 5_000, "temperature", 1));
            log.append(event("sensor-1", 10_000, "temperature", 1));
            log.append(event("sensor-1", 15_000, "temperature", 1));

            CollectingSink sink = new CollectingSink();
            RuntimeReport report = ReplayRunner.replay(
                    log, 0, 10_000, program, RuntimeConfig.defaults(), RuntimeSinks.collecting(sink));

            assertEquals(1, sink.records().size());
            assertEquals(0, sink.records().get(0).windowStartMillis());
            assertEquals(10_000, sink.records().get(0).windowEndMillis());
            assertEquals(number(2), value(sink.records().get(0), "n"));
            assertEquals(2, report.stats().eventsReceived());
        }
    }

    @Test
    void replayIsByteDeterministicAndDropsLateLogRecords() throws IOException {
        Path directory = tempDir.resolve("out-of-order");
        ChronoProgram program = compile("""
                pipeline counts {
                    source sensor_events
                    window tumbling 10s
                    aggregate count() as n
                    sink log
                }
                """);
        try (SegmentedLog log = SegmentedLog.open(directory)) {
            log.append(event("sensor-1", 5_000, "temperature", 1));
            log.append(event("sensor-1", 15_000, "temperature", 1));
            log.append(event("sensor-1", 1_000, "temperature", 1));

            CollectingSink firstSink = new CollectingSink();
            RuntimeReport first = ReplayRunner.replay(
                    log, 0, 20_000, program, RuntimeConfig.defaults(),
                    RuntimeSinks.collecting(firstSink));

            CollectingSink secondSink = new CollectingSink();
            RuntimeReport second = ReplayRunner.replay(
                    log, 0, 20_000, program, RuntimeConfig.defaults(),
                    RuntimeSinks.collecting(secondSink));

            assertEquals(first.outputSha256(), second.outputSha256());
            assertEquals(
                    firstSink.records().stream().map(OutputRecord::toJsonLine).toList(),
                    secondSink.records().stream().map(OutputRecord::toJsonLine).toList());
            assertEquals(2, firstSink.records().size());
            assertEquals(1, first.stats().pipelines().get(0).eventsLate());
            assertEquals(List.of(0L, 10_000L),
                    firstSink.records().stream().map(OutputRecord::windowStartMillis).toList());
        }
    }
}
