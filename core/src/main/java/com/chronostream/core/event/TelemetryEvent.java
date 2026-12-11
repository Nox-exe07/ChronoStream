package com.chronostream.core.event;

/**
 * Root of the sealed telemetry event hierarchy.
 *
 * <p>Every event carries the identity of the emitting device and an
 * application-supplied event timestamp in epoch milliseconds. Event time is the
 * only notion of time used by windowing and replay; wall-clock time is never
 * consulted for event ordering.</p>
 */
public sealed interface TelemetryEvent permits SensorEvent {

    /**
     * Returns the stable identifier of the device that produced this event.
     *
     * @return non-blank device identifier
     */
    String deviceId();

    /**
     * Returns the event timestamp in milliseconds since the Unix epoch.
     *
     * @return non-negative event timestamp
     */
    long timestampMillis();
}
