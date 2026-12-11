package com.chronostream.core.codec;

import com.chronostream.core.event.SensorEvent;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SensorEventCodecTest {

    @Test
    void encodingIsIndependentOfMapInsertionOrder() {
        Map<String, Double> first = new LinkedHashMap<>();
        first.put("temp", 80.0);
        first.put("vibration", 2.5);
        Map<String, Double> second = new HashMap<>();
        second.put("vibration", 2.5);
        second.put("temp", 80.0);

        assertArrayEquals(
                SensorEventCodec.encodeMeasurements(first),
                SensorEventCodec.encodeMeasurements(second));
    }

    @Test
    void roundTripsMeasurements() {
        Map<String, Double> measurements = Map.of("temp", 81.25, "vibration", 3.5, "humidity", 42.0);
        byte[] payload = SensorEventCodec.encodeMeasurements(measurements);

        Map<String, Double> decoded = SensorEventCodec.decodeMeasurements(payload);

        assertEquals(measurements, decoded);
        assertThrows(UnsupportedOperationException.class, () -> decoded.put("x", 1.0));
    }

    @Test
    void roundTripsWholeEvent() {
        SensorEvent event = new SensorEvent("device-7", 1_700_000_000_000L, Map.of("temp", 12.5));
        byte[] payload = SensorEventCodec.encode(event);

        SensorEvent decoded = SensorEventCodec.decode(event.deviceId(), event.timestampMillis(), payload);

        assertEquals(event, decoded);
        assertEquals(event.measurements(), decoded.measurements());
    }

    @Test
    void roundTripsEmptyMeasurements() {
        byte[] payload = SensorEventCodec.encodeMeasurements(Map.of());
        assertTrue(SensorEventCodec.decodeMeasurements(payload).isEmpty());
    }

    @Test
    void rejectsTruncatedPayload() {
        byte[] payload = SensorEventCodec.encodeMeasurements(Map.of("temp", 80.0));
        byte[] truncated = java.util.Arrays.copyOf(payload, payload.length - 1);

        assertThrows(MalformedEventPayloadException.class,
                () -> SensorEventCodec.decodeMeasurements(truncated));
    }

    @Test
    void rejectsTrailingBytes() {
        byte[] payload = SensorEventCodec.encodeMeasurements(Map.of("temp", 80.0));
        byte[] longer = java.util.Arrays.copyOf(payload, payload.length + 1);

        assertThrows(MalformedEventPayloadException.class,
                () -> SensorEventCodec.decodeMeasurements(longer));
    }

    @Test
    void rejectsUnsupportedVersion() {
        byte[] payload = SensorEventCodec.encodeMeasurements(Map.of("temp", 80.0));
        payload[0] = 99;

        assertThrows(MalformedEventPayloadException.class,
                () -> SensorEventCodec.decodeMeasurements(payload));
    }

    @Test
    void rejectsTooShortPayload() {
        assertThrows(MalformedEventPayloadException.class,
                () -> SensorEventCodec.decodeMeasurements(new byte[0]));
        assertThrows(MalformedEventPayloadException.class,
                () -> SensorEventCodec.decodeMeasurements(null));
    }

    @Test
    void rejectsNonFiniteValueDuringDecode() {
        ByteBuffer buffer = ByteBuffer.allocate(1 + 4 + 2 + 1 + 8).order(ByteOrder.BIG_ENDIAN);
        buffer.put((byte) SensorEventCodec.FORMAT_VERSION);
        buffer.putInt(1);
        buffer.putShort((short) 1);
        buffer.put((byte) 'x');
        buffer.putDouble(Double.NaN);

        assertThrows(MalformedEventPayloadException.class,
                () -> SensorEventCodec.decodeMeasurements(buffer.array()));
    }

    @Test
    void rejectsDuplicateMeasurementNames() {
        byte[] name = {'x'};
        ByteBuffer buffer = ByteBuffer.allocate(1 + 4 + (2 + name.length + 8) * 2).order(ByteOrder.BIG_ENDIAN);
        buffer.put((byte) SensorEventCodec.FORMAT_VERSION);
        buffer.putInt(2);
        for (int i = 0; i < 2; i++) {
            buffer.putShort((short) name.length);
            buffer.put(name);
            buffer.putDouble(i);
        }

        assertThrows(MalformedEventPayloadException.class,
                () -> SensorEventCodec.decodeMeasurements(buffer.array()));
    }

    @Test
    void rejectsInvalidUtf8Name() {
        ByteBuffer buffer = ByteBuffer.allocate(1 + 4 + 2 + 1 + 8).order(ByteOrder.BIG_ENDIAN);
        buffer.put((byte) SensorEventCodec.FORMAT_VERSION);
        buffer.putInt(1);
        buffer.putShort((short) 1);
        buffer.put((byte) 0xFF);
        buffer.putDouble(1.0);

        assertThrows(MalformedEventPayloadException.class,
                () -> SensorEventCodec.decodeMeasurements(buffer.array()));
    }

    @Test
    void rejectsOverlongMeasurementNameOnEncode() {
        String name = "a".repeat(SensorEventCodec.MAX_NAME_BYTES + 1);
        assertThrows(MalformedEventPayloadException.class,
                () -> SensorEventCodec.encodeMeasurements(Map.of(name, 1.0)));
    }

    @Test
    void rejectsNonFiniteValueOnEncode() {
        assertThrows(MalformedEventPayloadException.class,
                () -> SensorEventCodec.encodeMeasurements(Map.of("temp", Double.NEGATIVE_INFINITY)));
    }

    @Test
    void handlesUnicodeNames() {
        String name = "temp\u00b0C";
        byte[] payload = SensorEventCodec.encodeMeasurements(Map.of(name, 21.5));
        assertEquals(Map.of(name, 21.5), SensorEventCodec.decodeMeasurements(payload));
        assertEquals(name, new String(name.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8));
    }
}
