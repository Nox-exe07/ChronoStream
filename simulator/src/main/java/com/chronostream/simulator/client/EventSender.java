package com.chronostream.simulator.client;

import com.chronostream.core.event.SensorEvent;

import java.io.IOException;

/**
 * Transport-neutral client for sending simulated events to ingest.
 */
public interface EventSender extends AutoCloseable {

    /**
     * Sends one event.
     *
     * @param event event to send
     * @throws IOException when the event cannot be sent
     */
    void send(SensorEvent event) throws IOException;

    @Override
    void close();
}
