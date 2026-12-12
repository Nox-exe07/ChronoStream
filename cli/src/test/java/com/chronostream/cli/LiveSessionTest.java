package com.chronostream.cli;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.dsl.ChronoProgram;
import com.chronostream.dsl.DslCompiler;
import com.chronostream.log.SegmentedLog;
import com.chronostream.runtime.RuntimeConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LiveSessionTest {

    private static final String PROGRAM = """
            pipeline live_demo {
                source sensor_events
                filter temp >= 0
                group by device_id
                window tumbling 1s
                aggregate avg(temp) as avg_temp,
                          count() as samples
                emit where samples >= 1
                sink log
            }
            """;

    @Test
    void appendsToLogAndPublishesResults(@TempDir Path directory) throws Exception {
        ChronoProgram program = new DslCompiler().compile(PROGRAM);
        LiveHub hub = new LiveHub();
        try (SegmentedLog log = SegmentedLog.open(directory.resolve("log"));
                LiveSession session = new LiveSession(
                        log, program, new RuntimeConfig(0L, 10, 100), null, hub)) {
            session.sink().append(new SensorEvent(
                    "sensor-01", 1_000L, Map.of("temp", 20.0, "vibration", 1.0)));
            session.sink().append(new SensorEvent(
                    "sensor-01", 2_500L, Map.of("temp", 24.0, "vibration", 1.1)));
            assertEquals(2L, log.recordCount());
        }

        assertEquals(2L, hub.eventsReceived());
        assertTrue(hub.resultsEmitted() > 0L);
    }
}
