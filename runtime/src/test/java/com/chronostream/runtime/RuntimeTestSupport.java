package com.chronostream.runtime;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.dsl.ChronoProgram;
import com.chronostream.dsl.DslCompiler;
import com.chronostream.dsl.Expression;
import com.chronostream.dsl.SourceSpan;
import com.chronostream.dsl.ValueType;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class RuntimeTestSupport {

    static final SourceSpan SPAN = SourceSpan.point(1, 1, 0);
    private static final DslCompiler COMPILER = new DslCompiler();

    private RuntimeTestSupport() {
    }

    static ChronoProgram compile(String source) {
        return COMPILER.compile(source);
    }

    static SensorEvent event(String deviceId, long timestampMillis, Object... measurements) {
        Map<String, Double> values = new LinkedHashMap<>();
        for (int i = 0; i < measurements.length; i += 2) {
            values.put((String) measurements[i], ((Number) measurements[i + 1]).doubleValue());
        }
        return new SensorEvent(deviceId, timestampMillis, values);
    }

    static RuntimeValue.Number number(double value) {
        return new RuntimeValue.Number(value);
    }

    static RuntimeValue.Text text(String value) {
        return new RuntimeValue.Text(value);
    }

    static RuntimeValue.Bool bool(boolean value) {
        return new RuntimeValue.Bool(value);
    }

    static Expression.Field field(String name, ValueType type) {
        return new Expression.Field(name, type, SPAN);
    }

    static Expression.NumberLiteral numberLiteral(double value) {
        return new Expression.NumberLiteral(value, SPAN);
    }

    static Expression.StringLiteral stringLiteral(String value) {
        return new Expression.StringLiteral(value, SPAN);
    }

    static RuntimeValue value(OutputRecord record, String field) {
        for (OutputField outputField : record.fields()) {
            if (outputField.name().equals(field)) {
                return outputField.value();
            }
        }
        throw new AssertionError("missing field '" + field + "' in " + record);
    }

    static List<String> jsonLines(List<OutputRecord> records) {
        return records.stream().map(OutputRecord::toJsonLine).toList();
    }

    static Run run(ChronoProgram program, RuntimeConfig config, List<SensorEvent> events)
            throws IOException {
        CollectingSink sink = new CollectingSink();
        RuntimeReport report = ReplayRunner.run(program, events, config, RuntimeSinks.collecting(sink));
        return new Run(sink.records(), report);
    }

    record Run(List<OutputRecord> records, RuntimeReport report) {

        PipelineStats pipeline(String name) {
            return report.stats().pipelines().stream()
                    .filter(pipeline -> pipeline.pipeline().equals(name))
                    .findFirst()
                    .orElseThrow();
        }
    }
}
