package com.chronostream.log;

import com.chronostream.core.codec.SensorEventCodec;
import com.chronostream.core.event.SensorEvent;

import java.util.Arrays;
import java.util.Objects;

/**
 * One record read from the log.
 *
 * <p>The {@code offset} is a global, monotonically increasing byte offset in the
 * logical log. It can be passed back to
 * {@link SegmentedLog#readFrom(long)}. The payload is defensively copied on
 * construction and on access so callers cannot mutate stored data.</p>
 *
 * @param offset          global offset of the record's first byte
 * @param timestampMillis event time of the record
 * @param deviceId        emitting device
 * @param payload         encoded measurements
 */
public record LogRecord(long offset, long timestampMillis, String deviceId, byte[] payload) {

    /**
     * Validates and copies the record components.
     */
    public LogRecord {
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be non-negative, got " + offset);
        }
        if (timestampMillis < 0) {
            throw new IllegalArgumentException("timestampMillis must be non-negative, got " + timestampMillis);
        }
        if (deviceId == null || deviceId.isBlank()) {
            throw new IllegalArgumentException("deviceId must not be blank");
        }
        Objects.requireNonNull(payload, "payload must not be null");
        payload = payload.clone();
    }

    /**
     * Returns a defensive copy of the payload.
     *
     * @return copied payload bytes
     */
    @Override
    public byte[] payload() {
        return payload.clone();
    }

    /**
     * Decodes this record into a typed sensor event.
     *
     * @return decoded sensor event
     * @throws com.chronostream.core.codec.MalformedEventPayloadException when the payload is invalid
     */
    public SensorEvent toSensorEvent() {
        return SensorEventCodec.decode(deviceId, timestampMillis, payload);
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof LogRecord that)) {
            return false;
        }
        return offset == that.offset
                && timestampMillis == that.timestampMillis
                && deviceId.equals(that.deviceId)
                && Arrays.equals(payload, that.payload);
    }

    @Override
    public int hashCode() {
        int result = Long.hashCode(offset);
        result = 31 * result + Long.hashCode(timestampMillis);
        result = 31 * result + deviceId.hashCode();
        result = 31 * result + Arrays.hashCode(payload);
        return result;
    }
}
