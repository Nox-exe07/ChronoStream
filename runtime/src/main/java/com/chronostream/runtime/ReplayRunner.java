package com.chronostream.runtime;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.dsl.ChronoProgram;
import com.chronostream.log.LogRecord;
import com.chronostream.log.SegmentedLog;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Convenience entry points for deterministic batch replay.
 */
public final class ReplayRunner {

    private ReplayRunner() {
    }

    /**
     * Runs a program over events and closes all remaining windows.
     *
     * @param program     compiled program
     * @param events      input events in arrival order
     * @param config      runtime configuration
     * @param sinkFactory sink factory
     * @return final statistics and output digest
     * @throws IOException when a sink fails
     */
    public static RuntimeReport run(
            ChronoProgram program,
            Iterable<SensorEvent> events,
            RuntimeConfig config,
            SinkFactory sinkFactory) throws IOException {
        Objects.requireNonNull(program, "program must not be null");
        Objects.requireNonNull(events, "events must not be null");
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(sinkFactory, "sinkFactory must not be null");
        try (RuntimeEngine engine = RuntimeEngine.create(program, config, sinkFactory)) {
            engine.acceptAll(events);
            engine.flush();
            return engine.report();
        }
    }

    /**
     * Replays an event-time range from a segmented log in append order.
     *
     * @param log         source log
     * @param fromMillis  inclusive lower timestamp
     * @param toMillis    exclusive upper timestamp
     * @param program     compiled program
     * @param config      runtime configuration
     * @param sinkFactory sink factory
     * @return final statistics and output digest
     * @throws IOException when the log or a sink fails
     */
    public static RuntimeReport replay(
            SegmentedLog log,
            long fromMillis,
            long toMillis,
            ChronoProgram program,
            RuntimeConfig config,
            SinkFactory sinkFactory) throws IOException {
        Objects.requireNonNull(log, "log must not be null");
        List<LogRecord> records = log.readRange(fromMillis, toMillis);
        List<SensorEvent> events = new ArrayList<>(records.size());
        for (LogRecord record : records) {
            events.add(record.toSensorEvent());
        }
        return run(program, events, config, sinkFactory);
    }
}
