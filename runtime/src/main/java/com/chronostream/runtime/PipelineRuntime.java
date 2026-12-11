package com.chronostream.runtime;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.dsl.Aggregation;
import com.chronostream.dsl.Expression;
import com.chronostream.dsl.Pipeline;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Executes one compiled pipeline with deterministic event-time semantics.
 */
final class PipelineRuntime implements AutoCloseable {

    private final Pipeline pipeline;
    private final RuntimeConfig config;
    private final ResultSink sink;
    private final OutputObserver observer;
    private final WindowAssigner windowAssigner;
    private final TreeMap<WindowKey, WindowState> windows = new TreeMap<>();

    private long eventsReceived;
    private long eventsFiltered;
    private long eventsLate;
    private long windowsClosed;
    private long recordsEmitted;
    private long maxSeenTimestamp = Long.MIN_VALUE;
    private long watermark = Long.MIN_VALUE;

    PipelineRuntime(
            Pipeline pipeline,
            RuntimeConfig config,
            ResultSink sink,
            OutputObserver observer) {
        this.pipeline = Objects.requireNonNull(pipeline, "pipeline must not be null");
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.sink = Objects.requireNonNull(sink, "sink must not be null");
        this.observer = Objects.requireNonNull(observer, "observer must not be null");
        this.windowAssigner = pipeline.isAggregated()
                ? new WindowAssigner(pipeline.window().orElseThrow(
                        () -> new IllegalStateException("aggregated pipeline has no window")), config)
                : null;
    }

    void accept(SensorEvent event, Map<String, RuntimeValue> context) throws IOException {
        eventsReceived++;
        if (pipeline.filter().isPresent()
                && !ExpressionEvaluator.isTrue(
                        ExpressionEvaluator.evaluate(pipeline.filter().orElseThrow(), context))) {
            eventsFiltered++;
            return;
        }
        if (!pipeline.isAggregated()) {
            acceptRaw(event, context);
            return;
        }
        acceptAggregated(event, context);
    }

    private void acceptRaw(SensorEvent event, Map<String, RuntimeValue> context) throws IOException {
        if (pipeline.emitCondition().isPresent()
                && !ExpressionEvaluator.isTrue(
                        ExpressionEvaluator.evaluate(pipeline.emitCondition().orElseThrow(), context))) {
            return;
        }
        emit(new OutputRecord(
                pipeline.name(),
                event.timestampMillis(),
                event.timestampMillis(),
                EventContext.rawFields(event)));
    }

    private void acceptAggregated(SensorEvent event, Map<String, RuntimeValue> context)
            throws IOException {
        List<RuntimeValue> groupValues = groupValues(context);
        List<WindowKey> keys = windowAssigner.assign(event.timestampMillis(), groupValues);
        boolean accepted = false;
        for (WindowKey key : keys) {
            if (key.endMillis() <= watermark) {
                continue;
            }
            WindowState state = windows.get(key);
            if (state == null) {
                if (windows.size() >= config.maxOpenWindows()) {
                    throw new PipelineExecutionException(
                            "pipeline '" + pipeline.name() + "' exceeded maxOpenWindows "
                                    + config.maxOpenWindows());
                }
                state = new WindowState(pipeline.aggregations());
                windows.put(key, state);
            }
            state.add(context);
            accepted = true;
        }
        if (!accepted) {
            eventsLate++;
            return;
        }
        if (event.timestampMillis() > maxSeenTimestamp) {
            maxSeenTimestamp = event.timestampMillis();
            watermark = maxSeenTimestamp - config.allowedLatenessMillis();
        }
        closeReadyWindows();
    }

    private List<RuntimeValue> groupValues(Map<String, RuntimeValue> context) {
        List<RuntimeValue> values = new ArrayList<>(pipeline.groupBy().size());
        for (Expression.Field field : pipeline.groupBy()) {
            RuntimeValue value = context.get(field.name());
            values.add(value == null ? RuntimeValue.NULL : value);
        }
        return List.copyOf(values);
    }

    private void closeReadyWindows() throws IOException {
        Iterator<Map.Entry<WindowKey, WindowState>> iterator = windows.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<WindowKey, WindowState> entry = iterator.next();
            if (entry.getKey().endMillis() > watermark) {
                return;
            }
            iterator.remove();
            emitWindow(entry.getKey(), entry.getValue());
        }
    }

    private void emitWindow(WindowKey key, WindowState state) throws IOException {
        windowsClosed++;
        Map<String, RuntimeValue> output = new LinkedHashMap<>();
        List<OutputField> fields = new ArrayList<>(pipeline.groupBy().size() + state.size());
        for (int i = 0; i < pipeline.groupBy().size(); i++) {
            Expression.Field group = pipeline.groupBy().get(i);
            RuntimeValue value = key.groupValues().get(i);
            fields.add(new OutputField(group.name(), value));
            output.put(group.name(), value);
        }
        for (int i = 0; i < state.size(); i++) {
            Aggregation aggregation = pipeline.aggregations().get(i);
            RuntimeValue value = state.result(i);
            fields.add(new OutputField(aggregation.alias(), value));
            output.put(aggregation.alias(), value);
        }
        if (pipeline.emitCondition().isPresent()
                && !ExpressionEvaluator.isTrue(
                        ExpressionEvaluator.evaluate(pipeline.emitCondition().orElseThrow(), output))) {
            return;
        }
        emit(new OutputRecord(
                pipeline.name(),
                key.startMillis(),
                key.endMillis(),
                fields));
    }

    private void emit(OutputRecord record) throws IOException {
        sink.accept(record);
        observer.record(record);
        recordsEmitted++;
    }

    void flush() throws IOException {
        if (!pipeline.isAggregated()) {
            return;
        }
        Iterator<Map.Entry<WindowKey, WindowState>> iterator = windows.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<WindowKey, WindowState> entry = iterator.next();
            iterator.remove();
            emitWindow(entry.getKey(), entry.getValue());
        }
    }

    PipelineStats snapshot() {
        return new PipelineStats(
                pipeline.name(),
                eventsReceived,
                eventsFiltered,
                eventsLate,
                windowsClosed,
                recordsEmitted);
    }

    @Override
    public void close() throws IOException {
        sink.close();
    }
}
