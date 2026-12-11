package com.chronostream.runtime;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.dsl.ChronoProgram;
import com.chronostream.dsl.Pipeline;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Deterministic event-time execution engine for a compiled program.
 *
 * <p>Inputs are processed in the order supplied by the caller. Results are
 * emitted when a watermark closes a window, or when {@link #flush()} closes all
 * remaining windows. Output order is deterministic: pipelines in declaration
 * order and windows by end, start and group key.</p>
 *
 * <p>The engine never reads a wall clock. The SHA-256 digest in
 * {@link #report()} covers every emitted JSON line, making replay verification a
 * byte comparison of the digest.</p>
 */
public final class RuntimeEngine implements AutoCloseable {

    private final List<PipelineRuntime> pipelines;
    private final DigestObserver observer;
    private long eventsReceived;
    private boolean closed;

    private RuntimeEngine(List<PipelineRuntime> pipelines, DigestObserver observer) {
        this.pipelines = List.copyOf(pipelines);
        this.observer = observer;
    }

    /**
     * Creates an engine and one sink per pipeline.
     *
     * @param program     compiled program
     * @param config      runtime limits and lateness
     * @param sinkFactory sink factory
     * @return open engine
     * @throws IOException when a sink cannot be created
     */
    public static RuntimeEngine create(
            ChronoProgram program,
            RuntimeConfig config,
            SinkFactory sinkFactory) throws IOException {
        Objects.requireNonNull(program, "program must not be null");
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(sinkFactory, "sinkFactory must not be null");

        DigestObserver observer = new DigestObserver();
        List<PipelineRuntime> runtimes = new ArrayList<>(program.pipelines().size());
        try {
            for (Pipeline pipeline : program.pipelines()) {
                ResultSink sink = sinkFactory.create(pipeline);
                if (sink == null) {
                    throw new IOException("sink factory returned null for pipeline '" + pipeline.name() + "'");
                }
                try {
                    runtimes.add(new PipelineRuntime(pipeline, config, sink, observer));
                } catch (RuntimeException e) {
                    try {
                        sink.close();
                    } catch (IOException suppressed) {
                        e.addSuppressed(suppressed);
                    }
                    throw e;
                }
            }
            return new RuntimeEngine(runtimes, observer);
        } catch (IOException | RuntimeException e) {
            for (PipelineRuntime runtime : runtimes) {
                try {
                    runtime.close();
                } catch (IOException suppressed) {
                    e.addSuppressed(suppressed);
                }
            }
            throw e;
        }
    }

    /**
     * Feeds one event to every pipeline.
     *
     * @param event event to process
     * @throws IOException when a sink fails
     */
    public void accept(SensorEvent event) throws IOException {
        ensureOpen();
        Objects.requireNonNull(event, "event must not be null");
        Map<String, RuntimeValue> context = EventContext.values(event);
        eventsReceived++;
        for (PipelineRuntime pipeline : pipelines) {
            pipeline.accept(event, context);
        }
    }

    /**
     * Feeds events in iteration order.
     *
     * @param events events to process
     * @throws IOException when a sink fails
     */
    public void acceptAll(Iterable<SensorEvent> events) throws IOException {
        ensureOpen();
        Objects.requireNonNull(events, "events must not be null");
        for (SensorEvent event : events) {
            accept(event);
        }
    }

    /**
     * Closes every remaining window in deterministic order.
     *
     * @throws IOException when a sink fails
     */
    public void flush() throws IOException {
        ensureOpen();
        for (PipelineRuntime pipeline : pipelines) {
            pipeline.flush();
        }
    }

    /**
     * Returns current execution statistics.
     *
     * @return immutable counters
     */
    public RuntimeStats stats() {
        List<PipelineStats> snapshots = new ArrayList<>(pipelines.size());
        for (PipelineRuntime pipeline : pipelines) {
            snapshots.add(pipeline.snapshot());
        }
        return new RuntimeStats(eventsReceived, observer.records(), snapshots);
    }

    /**
     * Returns the SHA-256 of all emitted NDJSON lines.
     *
     * @return lowercase hex digest
     */
    public String outputSha256() {
        return observer.sha256();
    }

    /**
     * Returns current statistics and output digest.
     *
     * @return immutable report
     */
    public RuntimeReport report() {
        return new RuntimeReport(stats(), outputSha256());
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        IOException failure = null;
        for (PipelineRuntime pipeline : pipelines) {
            try {
                pipeline.close();
            } catch (IOException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("engine is closed");
        }
    }
}
