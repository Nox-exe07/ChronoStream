package com.chronostream.ingest;

import com.chronostream.core.event.SensorEvent;

import java.io.IOException;

/**
 * Destination for validated sensor events.
 *
 * <p>The production implementation is a thin adapter over
 * {@link com.chronostream.log.SegmentedLog}. Keeping ingest behind this small
 * interface makes backpressure and failure behaviour testable without touching
 * the filesystem.</p>
 */
@FunctionalInterface
public interface EventSink {

    /**
     * Appends one event.
     *
     * @param event validated event
     * @throws IOException when the event cannot be stored
     */
    void append(SensorEvent event) throws IOException;
}
