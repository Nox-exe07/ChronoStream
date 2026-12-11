package com.chronostream.log;

import com.chronostream.core.codec.SensorEventCodec;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LogValueTypesTest {

    @Test
    void defaultsMatchTheDocumentedProductionValues() {
        LogConfig defaults = LogConfig.defaults();
        assertEquals(64 * 1024 * 1024, defaults.segmentSizeBytes());
        assertEquals(4 * 1024, defaults.indexIntervalBytes());
        assertEquals(16 * 1024 * 1024, defaults.maxRecordSizeBytes());
        assertEquals(false, defaults.fsyncOnAppend());
    }

    @Test
    void rejectsInvalidConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new LogConfig(128, 32, 64, false));
        assertThrows(IllegalArgumentException.class, () -> new LogConfig(512, 8, 64, false));
        assertThrows(IllegalArgumentException.class, () -> new LogConfig(512, 1024, 64, false));
        assertThrows(IllegalArgumentException.class, () -> new LogConfig(512, 32, 32, false));
        assertThrows(IllegalArgumentException.class, () -> new LogConfig(512, 32, 1024, false));
    }

    @Test
    void logRecordCopiesPayloadDefensively() {
        byte[] payload = SensorEventCodec.encodeMeasurements(Map.of("temp", 20.0));
        LogRecord record = new LogRecord(0L, 100L, "device", payload);
        payload[0] = (byte) 0xEE;

        assertNotEquals(payload[0], record.payload()[0]);
        byte[] returned = record.payload();
        returned[0] = (byte) 0xDD;
        assertNotEquals(returned[0], record.payload()[0]);
    }

    @Test
    void logRecordEqualityIsValueBasedForPayloads() {
        byte[] first = SensorEventCodec.encodeMeasurements(Map.of("temp", 20.0));
        byte[] second = first.clone();
        LogRecord a = new LogRecord(0L, 100L, "device", first);
        LogRecord b = new LogRecord(0L, 100L, "device", second);
        LogRecord c = new LogRecord(1L, 100L, "device", second);

        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertNotEquals(a, c);
    }

    @Test
    void logRecordDecodesToSensorEvent() {
        byte[] payload = SensorEventCodec.encodeMeasurements(Map.of("temp", 20.0));
        LogRecord record = new LogRecord(5L, 100L, "device", payload);

        assertEquals(20.0, record.toSensorEvent().requireMeasurement("temp"));
        assertEquals("device", record.toSensorEvent().deviceId());
        assertEquals(100L, record.toSensorEvent().timestampMillis());
    }

    @Test
    void logRecordValidatesComponents() {
        assertThrows(IllegalArgumentException.class, () -> new LogRecord(-1L, 1L, "d", new byte[0]));
        assertThrows(IllegalArgumentException.class, () -> new LogRecord(0L, -1L, "d", new byte[0]));
        assertThrows(IllegalArgumentException.class, () -> new LogRecord(0L, 1L, " ", new byte[0]));
        assertThrows(NullPointerException.class, () -> new LogRecord(0L, 1L, "d", null));
    }

    @Test
    void segmentInfoRejectsInconsistentEmptyBounds() {
        assertThrows(IllegalArgumentException.class,
                () -> new SegmentInfo(0, 0, 0, 0, 10, 20, 0));
        SegmentInfo empty = new SegmentInfo(0, 0, 0, 0, -1, -1, 0);
        assertEquals(true, empty.isEmpty());
        SegmentInfo populated = new SegmentInfo(0, 0, 10, 1, 10, 20, 1);
        assertEquals(false, populated.isEmpty());
    }

    @Test
    void rawPayloadIsReadBackAsBytes() {
        byte[] payload = {1, 2, 3};
        LogRecord record = new LogRecord(0L, 1L, "d", payload);
        assertArrayEquals(new byte[]{1, 2, 3}, record.payload());
    }
}
