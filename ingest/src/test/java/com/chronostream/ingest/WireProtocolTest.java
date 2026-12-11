package com.chronostream.ingest;

import com.chronostream.core.codec.SensorEventCodec;
import com.chronostream.core.event.SensorEvent;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WireProtocolTest {

    private static final int MAX = 4_096;

    private static SensorEvent event() {
        return new SensorEvent("device-7", 1_700_000_000_000L, Map.of("temp", 80.5, "vibration", 2.5));
    }

    @Test
    void roundTripsEvents() throws Exception {
        SensorEvent event = event();
        byte[] message = WireProtocol.encode(event);

        assertEquals(event, WireProtocol.decode(message, MAX));
        assertEquals(WireProtocol.encode(event).length, WireProtocol.encodedSize(event));
        assertEquals(
                WireProtocol.FIXED_OVERHEAD_BYTES + "device-7".length()
                        + SensorEventCodec.encode(event).length,
                message.length);
    }

    @Test
    void roundTripsUnicodeDeviceAndEmptyMeasurements() throws Exception {
        SensorEvent event = new SensorEvent("d\u00e9vice-\u03a9", 42L, Map.of());
        assertEquals(event, WireProtocol.decode(WireProtocol.encode(event), MAX));
    }

    @Test
    void decodesFromBufferSlice() throws Exception {
        SensorEvent event = event();
        byte[] message = WireProtocol.encode(event);
        byte[] padded = new byte[message.length + 11];
        System.arraycopy(message, 0, padded, 5, message.length);

        assertEquals(event, WireProtocol.decode(padded, 5, message.length, MAX));
        assertThrows(WireFormatException.class, () -> WireProtocol.decode(padded, 5, message.length + 1, MAX));
        assertThrows(WireFormatException.class, () -> WireProtocol.decode(padded, -1, message.length, MAX));
    }

    @Test
    void rejectsBadMagicAndVersion() {
        byte[] message = WireProtocol.encode(event());
        byte[] badMagic = message.clone();
        badMagic[0] = 0;
        assertInvalid(badMagic);

        byte[] badVersion = message.clone();
        badVersion[1] = 99;
        assertInvalid(badVersion);
    }

    @Test
    void rejectsInvalidDeviceIds() {
        byte[] message = WireProtocol.encode(event());
        byte[] zeroLength = message.clone();
        zeroLength[2] = 0;
        zeroLength[3] = 0;
        assertInvalid(zeroLength);

        byte[] blank = message.clone();
        Arrays.fill(blank, 4, 4 + "device-7".length(), (byte) ' ');
        assertInvalid(blank);

        byte[] invalidUtf8 = message.clone();
        invalidUtf8[4] = (byte) 0xFF;
        assertInvalid(invalidUtf8);

        byte[] overrun = message.clone();
        ByteBuffer.wrap(overrun).putShort(2, (short) 0xFFFF);
        assertInvalid(overrun);
    }

    @Test
    void rejectsNegativeTimestamp() {
        byte[] message = WireProtocol.encode(event());
        int timestampOffset = 4 + "device-7".length();
        Arrays.fill(message, timestampOffset, timestampOffset + 8, (byte) 0xFF);
        assertInvalid(message);
    }

    @Test
    void rejectsInvalidPayloadLengthAndPayload() {
        byte[] message = WireProtocol.encode(event());
        int payloadLengthOffset = 4 + "device-7".length() + 8;
        byte[] negativeLength = message.clone();
        ByteBuffer.wrap(negativeLength).putInt(payloadLengthOffset, -1);
        assertInvalid(negativeLength);

        byte[] tooLong = message.clone();
        ByteBuffer.wrap(tooLong).putInt(payloadLengthOffset, Integer.MAX_VALUE);
        assertInvalid(tooLong);

        byte[] mismatched = message.clone();
        ByteBuffer.wrap(mismatched).putInt(payloadLengthOffset, 1);
        assertInvalid(mismatched);

        byte[] invalidPayload = message.clone();
        invalidPayload[payloadLengthOffset + 4] = 99;
        assertInvalid(invalidPayload);
    }

    @Test
    void rejectsTruncatedTrailingAndOversizedMessages() {
        byte[] message = WireProtocol.encode(event());
        assertInvalid(Arrays.copyOf(message, message.length - 1));
        assertInvalid(Arrays.copyOf(message, message.length + 1));
        assertInvalid(new byte[10]);
        assertThrows(WireFormatException.class, () -> WireProtocol.decode(message, message.length - 1));
        assertThrows(WireFormatException.class,
                () -> WireProtocol.decode(new byte[0], 0, 0, MAX));
    }

    @Test
    void writesAndReadsLengthPrefixedFrames() throws Exception {
        SensorEvent event = event();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            WireProtocol.writeFrame(output, event, MAX);
        }

        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            assertEquals(event, WireProtocol.readFrame(input, MAX));
            assertNull(WireProtocol.readFrame(input, MAX));
        }
    }

    @Test
    void rejectsInvalidFrameHeadersAndBodies() {
        assertThrows(WireFormatException.class,
                () -> WireProtocol.readFrame(stream(new byte[]{0, 0, 0, 0}), MAX));
        assertThrows(WireFormatException.class,
                () -> WireProtocol.readFrame(stream(new byte[]{0, 0, 1}), MAX));
        assertThrows(WireFormatException.class,
                () -> WireProtocol.readFrame(stream(new byte[]{0, 0, 0x10, 0x01}), MAX));
        assertThrows(WireFormatException.class,
                () -> WireProtocol.readFrame(stream(new byte[]{0, 0, 0, 100, 1, 2, 3}), MAX));
        assertThrows(WireFormatException.class,
                () -> WireProtocol.readFrame(stream(new byte[]{0, 0, 0, 0}), 0));
    }

    @Test
    void refusesToWriteFramesOverTheLimit() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream output = new DataOutputStream(bytes);
        assertThrows(WireFormatException.class, () -> WireProtocol.writeFrame(output, event(), 8));
    }

    private static DataInputStream stream(byte[] bytes) {
        return new DataInputStream(new ByteArrayInputStream(bytes));
    }

    private static void assertInvalid(byte[] message) {
        assertThrows(WireFormatException.class, () -> WireProtocol.decode(message, MAX));
    }
}
