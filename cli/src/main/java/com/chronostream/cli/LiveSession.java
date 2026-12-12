package com.chronostream.cli;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.dsl.ChronoProgram;
import com.chronostream.ingest.EventSink;
import com.chronostream.log.SegmentedLog;
import com.chronostream.runtime.OutputRecord;
import com.chronostream.runtime.ResultSink;
import com.chronostream.runtime.RuntimeConfig;
import com.chronostream.runtime.RuntimeEngine;
import com.chronostream.runtime.RuntimeSinks;
import com.chronostream.runtime.SinkFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Objects;

/**
 * Wires one live runtime to the segmented log and the SSE hub.
 *
 * <p>Ingest workers and the optional synthetic feed share this sink, so the log
 * append and engine accept happen under one lock. The runtime engine is not
 * thread-safe by design.</p>
 */
final class LiveSession implements AutoCloseable {

    private final LiveHub hub;
    private final RuntimeEngine engine;
    private final EventSink sink;
    private final Object lock = new Object();

    LiveSession(
            SegmentedLog log,
            ChronoProgram program,
            RuntimeConfig config,
            Path outputDirectory,
            LiveHub hub) throws IOException {
        Objects.requireNonNull(log, "log must not be null");
        Objects.requireNonNull(program, "program must not be null");
        Objects.requireNonNull(config, "config must not be null");
        this.hub = Objects.requireNonNull(hub, "hub must not be null");

        SinkFactory fileFactory = outputDirectory == null
                ? null
                : RuntimeSinks.directory(outputDirectory);
        SinkFactory liveFactory = pipeline -> {
            ResultSink fileSink = fileFactory == null ? null : fileFactory.create(pipeline);
            return new ResultSink() {
                @Override
                public void accept(OutputRecord record) throws IOException {
                    hub.publishResult(record);
                    if (fileSink != null) {
                        fileSink.accept(record);
                    }
                }

                @Override
                public void close() throws IOException {
                    if (fileSink != null) {
                        fileSink.close();
                    }
                }
            };
        };
        this.engine = RuntimeEngine.create(program, config, liveFactory);
        this.sink = event -> {
            synchronized (lock) {
                log.append(event);
                hub.publishInput(event);
                engine.accept(event);
            }
        };
    }

    EventSink sink() {
        return sink;
    }

    @Override
    public void close() throws IOException {
        synchronized (lock) {
            IOException failure = null;
            try {
                engine.flush();
            } catch (IOException e) {
                failure = e;
            }
            try {
                engine.close();
            } catch (IOException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            } finally {
                hub.close();
            }
            if (failure != null) {
                throw failure;
            }
        }
    }
}
