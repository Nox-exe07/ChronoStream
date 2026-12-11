package com.chronostream.runtime;

/**
 * Per-pipeline execution counters.
 *
 * @param pipeline       pipeline name
 * @param eventsReceived events offered to this pipeline
 * @param eventsFiltered events rejected by the filter
 * @param eventsLate     events dropped because their windows had closed
 * @param windowsClosed  windows closed by watermark or flush
 * @param recordsEmitted output records accepted by the sink
 */
public record PipelineStats(
        String pipeline,
        long eventsReceived,
        long eventsFiltered,
        long eventsLate,
        long windowsClosed,
        long recordsEmitted) {

    /**
     * Validates the counters.
     */
    public PipelineStats {
        if (pipeline == null || pipeline.isBlank()) {
            throw new IllegalArgumentException("pipeline must not be blank");
        }
        if (eventsReceived < 0 || eventsFiltered < 0 || eventsLate < 0
                || windowsClosed < 0 || recordsEmitted < 0) {
            throw new IllegalArgumentException("statistics must be non-negative");
        }
        if (eventsFiltered + eventsLate > eventsReceived) {
            throw new IllegalArgumentException(
                    "filtered and late events cannot exceed received events");
        }
        if (recordsEmitted > windowsClosed && windowsClosed > 0) {
            throw new IllegalArgumentException(
                    "emitted records cannot exceed closed windows for windowed pipelines");
        }
    }
}
