package com.chronostream.runtime;

import java.util.List;
import java.util.Objects;

/**
 * Aggregate execution counters for one engine run.
 *
 * @param eventsReceived total events offered to the engine
 * @param recordsEmitted total records handed to sinks
 * @param pipelines      per-pipeline counters in declaration order
 */
public record RuntimeStats(long eventsReceived, long recordsEmitted, List<PipelineStats> pipelines) {

    /**
     * Validates and copies the statistics.
     */
    public RuntimeStats {
        if (eventsReceived < 0 || recordsEmitted < 0) {
            throw new IllegalArgumentException("statistics must be non-negative");
        }
        Objects.requireNonNull(pipelines, "pipelines must not be null");
        pipelines = List.copyOf(pipelines);
        long pipelineRecords = 0;
        for (PipelineStats pipeline : pipelines) {
            Objects.requireNonNull(pipeline, "pipelines must not contain null");
            pipelineRecords += pipeline.recordsEmitted();
        }
        if (pipelineRecords != recordsEmitted) {
            throw new IllegalArgumentException(
                    "recordsEmitted does not match per-pipeline totals");
        }
    }
}
