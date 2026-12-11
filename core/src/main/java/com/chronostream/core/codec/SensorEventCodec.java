package com.chronostream.core.codec;

import com.chronostream.core.event.SensorEvent;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

/**
 * Deterministic binary codec for sensor measurement payloads.
 *
 * <p>Layout (big-endian):</p>
 * <pre>
 * [version:u8] [count:i32]
 * repeated count times, sorted by measurement name:
 *   [nameLength:u16] [nameUtf8:bytes] [value:f64]
 * </pre>
 *
 * <p>Sorting the names makes the payload byte-identical for logically equal
 * events. This is a prerequisite for deterministic replay and content-hashed
 * rule versions.</p>
 */
public final class SensorEventCodec {

    /** Current payload format version. */
    public static final int FORMAT_VERSION = 1;

    /** Hard upper bound for a single payload, protecting the log from absurd inputs. */
    public static final int MAX_PAYLOAD_BYTES = 16 * 1024 * 1024;

    /** Maximum number of measurements accepted in one payload. */
    public static final int MAX_MEASUREMENTS = 10_000;

    /** Maximum encoded length of a measurement name. */
    public static final int MAX_NAME_BYTES = 1_024;

    private static final int PREFIX_BYTES = 1 + Integer.BYTES;
    private static final int ENTRY_OVERHEAD_BYTES = Short.BYTES + Double.BYTES;

    private SensorEventCodec() {
    }

    /**
     * Encodes an event's measurements.
     *
     * @param event event to encode
     * @return deterministic payload bytes
     * @throws MalformedEventPayloadException when the payload exceeds codec limits
     */
    public static byte[] encode(SensorEvent event) {
        return encodeMeasurements(event.measurements());
    }

    /**
     * Encodes a measurement map. Keys are sorted before writing.
     *
     * @param measurements finite values keyed by non-blank names
     * @return deterministic payload bytes
     * @throws MalformedEventPayloadException when the payload exceeds codec limits
     */
    public static byte[] encodeMeasurements(Map<String, Double> measurements) {
        if (measurements == null) {
            throw new MalformedEventPayloadException("measurements must not be null");
        }
        if (measurements.size() > MAX_MEASUREMENTS) {
            throw new MalformedEventPayloadException(
                    "too many measurements: " + measurements.size() + " > " + MAX_MEASUREMENTS);
        }

        TreeMap<String, Double> sorted = new TreeMap<>();
        long encodedSize = PREFIX_BYTES;
        for (Map.Entry<String, Double> entry : measurements.entrySet()) {
            String name = entry.getKey();
            Double value = entry.getValue();
            if (name == null || name.isBlank()) {
                throw new MalformedEventPayloadException("measurement names must not be blank");
            }
            if (value == null || !Double.isFinite(value)) {
                throw new MalformedEventPayloadException(
                        "measurement '" + name + "' must be finite, got " + value);
            }
            byte[] nameBytes = name.getBytes(StandardCharsets.UTF_8);
            if (nameBytes.length > MAX_NAME_BYTES) {
                throw new MalformedEventPayloadException(
                        "measurement name too long: " + nameBytes.length + " > " + MAX_NAME_BYTES + " bytes");
            }
            sorted.put(name, value);
            encodedSize += ENTRY_OVERHEAD_BYTES + nameBytes.length;
            if (encodedSize > MAX_PAYLOAD_BYTES) {
                throw new MalformedEventPayloadException(
                        "encoded payload exceeds " + MAX_PAYLOAD_BYTES + " bytes");
            }
        }

        ByteBuffer buffer = ByteBuffer.allocate((int) encodedSize).order(ByteOrder.BIG_ENDIAN);
        buffer.put((byte) FORMAT_VERSION);
        buffer.putInt(sorted.size());
        for (Map.Entry<String, Double> entry : sorted.entrySet()) {
            byte[] nameBytes = entry.getKey().getBytes(StandardCharsets.UTF_8);
            buffer.putShort((short) nameBytes.length);
            buffer.put(nameBytes);
            buffer.putDouble(entry.getValue());
        }
        return buffer.array();
    }

    /**
     * Decodes a measurement payload with full bounds and UTF-8 validation.
     *
     * @param payload encoded bytes
     * @return unmodifiable map sorted by measurement name
     * @throws MalformedEventPayloadException when the payload is truncated, corrupt or unsupported
     */
    public static Map<String, Double> decodeMeasurements(byte[] payload) {
        if (payload == null) {
            throw new MalformedEventPayloadException("payload must not be null");
        }
        if (payload.length > MAX_PAYLOAD_BYTES) {
            throw new MalformedEventPayloadException(
                    "payload exceeds " + MAX_PAYLOAD_BYTES + " bytes: " + payload.length);
        }
        if (payload.length < PREFIX_BYTES) {
            throw new MalformedEventPayloadException("payload truncated before version/count header");
        }

        ByteBuffer buffer = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
        int version = Byte.toUnsignedInt(buffer.get());
        if (version != FORMAT_VERSION) {
            throw new MalformedEventPayloadException("unsupported payload version " + version);
        }
        int count = buffer.getInt();
        if (count < 0 || count > MAX_MEASUREMENTS) {
            throw new MalformedEventPayloadException("invalid measurement count " + count);
        }
        if ((long) count * (2L + 1L + Double.BYTES) > buffer.remaining()) {
            throw new MalformedEventPayloadException(
                    "payload has " + buffer.remaining() + " bytes left but declares " + count + " measurements");
        }

        TreeMap<String, Double> measurements = new TreeMap<>();
        for (int i = 0; i < count; i++) {
            if (buffer.remaining() < Short.BYTES) {
                throw new MalformedEventPayloadException("payload truncated in measurement name length");
            }
            int nameLength = Short.toUnsignedInt(buffer.getShort());
            if (nameLength == 0 || nameLength > MAX_NAME_BYTES) {
                throw new MalformedEventPayloadException("invalid measurement name length " + nameLength);
            }
            if (buffer.remaining() < nameLength + Double.BYTES) {
                throw new MalformedEventPayloadException("payload truncated in measurement '" + i + "'");
            }
            byte[] nameBytes = new byte[nameLength];
            buffer.get(nameBytes);
            String name = decodeUtf8(nameBytes);
            if (name.isBlank()) {
                throw new MalformedEventPayloadException("measurement name must not be blank");
            }
            double value = buffer.getDouble();
            if (!Double.isFinite(value)) {
                throw new MalformedEventPayloadException(
                        "measurement '" + name + "' must be finite, got " + value);
            }
            if (measurements.putIfAbsent(name, value) != null) {
                throw new MalformedEventPayloadException("duplicate measurement name '" + name + "'");
            }
        }
        if (buffer.hasRemaining()) {
            throw new MalformedEventPayloadException(
                    "payload has " + buffer.remaining() + " trailing bytes");
        }
        return Collections.unmodifiableMap(measurements);
    }

    /**
     * Rebuilds a typed sensor event from a stored device id, timestamp and payload.
     *
     * @param deviceId        device identifier
     * @param timestampMillis event time
     * @param payload         encoded measurements
     * @return decoded event
     * @throws MalformedEventPayloadException when the payload is invalid
     */
    public static SensorEvent decode(String deviceId, long timestampMillis, byte[] payload) {
        return new SensorEvent(deviceId, timestampMillis, decodeMeasurements(payload));
    }

    private static String decodeUtf8(byte[] bytes) {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new MalformedEventPayloadException("measurement name is not valid UTF-8", e);
        }
    }
}
