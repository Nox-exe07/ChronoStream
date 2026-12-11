package com.chronostream.ingest;

import com.chronostream.core.codec.MalformedEventPayloadException;
import com.chronostream.core.codec.SensorEventCodec;
import com.chronostream.core.event.SensorEvent;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * Binary wire protocol shared by the TCP/UDP ingest gateway and simulators.
 *
 * <p>Message layout (big-endian):</p>
 * <pre>
 * [magic:u8=0xC5] [version:u8=1] [deviceIdLength:u16] [deviceIdUtf8]
 * [timestamp:i64] [payloadLength:i32] [payload]
 * </pre>
 *
 * <p>The payload is the deterministic format produced by
 * {@link SensorEventCodec}. TCP adds a 4-byte big-endian message length prefix;
 * one UDP datagram carries exactly one message. Every length is bounds-checked
 * before allocation so malicious clients cannot force huge buffers.</p>
 */
public final class WireProtocol {

    /** Frame magic byte. */
    public static final int MAGIC = 0xC5;

    /** Current protocol version. */
    public static final int VERSION = 1;

    /** Maximum UTF-8 device id length. */
    public static final int MAX_DEVICE_ID_BYTES = 0xFFFF;

    /** Bytes present in every message besides device id and payload. */
    public static final int FIXED_OVERHEAD_BYTES = 2 + Short.BYTES + Long.BYTES + Integer.BYTES;

    private static final int DEVICE_LENGTH_OFFSET = 2;
    private static final int DEVICE_OFFSET = 4;
    private static final int MIN_MESSAGE_BYTES = FIXED_OVERHEAD_BYTES + 1 + 5;

    private WireProtocol() {
    }

    /**
     * Encodes a typed event into one wire message.
     *
     * @param event event to encode
     * @return message bytes, without the TCP length prefix
     */
    public static byte[] encode(SensorEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        byte[] deviceBytes = event.deviceId().getBytes(StandardCharsets.UTF_8);
        if (deviceBytes.length == 0 || deviceBytes.length > MAX_DEVICE_ID_BYTES) {
            throw new IllegalArgumentException(
                    "deviceId must encode to 1.." + MAX_DEVICE_ID_BYTES + " UTF-8 bytes");
        }
        byte[] payload = SensorEventCodec.encode(event);
        long totalLength = (long) FIXED_OVERHEAD_BYTES + deviceBytes.length + payload.length;
        if (totalLength > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("wire message too large: " + totalLength);
        }

        ByteBuffer buffer = ByteBuffer.allocate((int) totalLength).order(ByteOrder.BIG_ENDIAN);
        buffer.put((byte) MAGIC);
        buffer.put((byte) VERSION);
        buffer.putShort((short) deviceBytes.length);
        buffer.put(deviceBytes);
        buffer.putLong(event.timestampMillis());
        buffer.putInt(payload.length);
        buffer.put(payload);
        return buffer.array();
    }

    /**
     * Decodes a wire message.
     *
     * @param message         message bytes, without the TCP length prefix
     * @param maxMessageBytes maximum accepted message size
     * @return decoded event
     * @throws WireFormatException when the message is invalid or unsupported
     */
    public static SensorEvent decode(byte[] message, int maxMessageBytes) throws WireFormatException {
        Objects.requireNonNull(message, "message must not be null");
        return decode(message, 0, message.length, maxMessageBytes);
    }

    /**
     * Decodes a wire message from a slice of a larger buffer.
     *
     * @param buffer          backing array, which may be larger than the message
     * @param offset          first message byte
     * @param length          message length
     * @param maxMessageBytes maximum accepted message size
     * @return decoded event
     * @throws WireFormatException when the message is invalid or unsupported
     */
    public static SensorEvent decode(byte[] buffer, int offset, int length, int maxMessageBytes)
            throws WireFormatException {
        Objects.requireNonNull(buffer, "buffer must not be null");
        if (maxMessageBytes <= 0) {
            throw new WireFormatException("maxMessageBytes must be positive");
        }
        if (offset < 0 || length < 0 || offset > buffer.length - length) {
            throw new WireFormatException("invalid buffer slice offset=" + offset + " length=" + length);
        }
        if (length > maxMessageBytes) {
            throw new WireFormatException(
                    "message length " + length + " exceeds maximum " + maxMessageBytes);
        }
        if (length < MIN_MESSAGE_BYTES) {
            throw new WireFormatException("message too short: " + length + " bytes");
        }

        ByteBuffer view = ByteBuffer.wrap(buffer, offset, length).slice().order(ByteOrder.BIG_ENDIAN);
        int magic = Byte.toUnsignedInt(view.get());
        if (magic != MAGIC) {
            throw new WireFormatException("bad magic 0x" + Integer.toHexString(magic));
        }
        int version = Byte.toUnsignedInt(view.get());
        if (version != VERSION) {
            throw new WireFormatException("unsupported protocol version " + version);
        }
        int deviceLength = Short.toUnsignedInt(view.getShort(DEVICE_LENGTH_OFFSET));
        if (deviceLength == 0 || deviceLength > MAX_DEVICE_ID_BYTES) {
            throw new WireFormatException("invalid device id length " + deviceLength);
        }
        if (deviceLength > length - FIXED_OVERHEAD_BYTES) {
            throw new WireFormatException("device id length overruns message");
        }

        byte[] deviceBytes = new byte[deviceLength];
        view.position(DEVICE_OFFSET);
        view.get(deviceBytes);
        String deviceId = decodeUtf8(deviceBytes);
        if (deviceId.isBlank()) {
            throw new WireFormatException("blank device id");
        }
        long timestampMillis = view.getLong();
        if (timestampMillis < 0) {
            throw new WireFormatException("negative timestamp " + timestampMillis);
        }
        int payloadLength = view.getInt();
        if (payloadLength < 0 || payloadLength > SensorEventCodec.MAX_PAYLOAD_BYTES) {
            throw new WireFormatException("invalid payload length " + payloadLength);
        }
        if (view.remaining() != payloadLength) {
            throw new WireFormatException(
                    "payload length " + payloadLength + " does not match remaining " + view.remaining());
        }
        byte[] payload = new byte[payloadLength];
        view.get(payload);
        try {
            return SensorEventCodec.decode(deviceId, timestampMillis, payload);
        } catch (MalformedEventPayloadException e) {
            throw new WireFormatException("invalid sensor payload: " + e.getMessage(), e);
        }
    }

    /**
     * Writes one length-prefixed frame. The caller controls flushing.
     *
     * @param output        destination stream
     * @param event         event to write
     * @param maxFrameBytes maximum message size
     * @throws IOException when the event is too large or the write fails
     */
    public static void writeFrame(DataOutputStream output, SensorEvent event, int maxFrameBytes)
            throws IOException {
        Objects.requireNonNull(output, "output must not be null");
        byte[] message = encode(event);
        if (message.length > maxFrameBytes) {
            throw new WireFormatException(
                    "message length " + message.length + " exceeds maximum " + maxFrameBytes);
        }
        output.writeInt(message.length);
        output.write(message);
    }

    /**
     * Reads one length-prefixed frame and decodes it.
     *
     * @param input         source stream
     * @param maxFrameBytes maximum accepted message size
     * @return decoded event, or {@code null} on a clean end of stream
     * @throws IOException when the stream is truncated or the frame is invalid
     */
    public static SensorEvent readFrame(DataInputStream input, int maxFrameBytes) throws IOException {
        byte[] message = readFrameBytes(input, maxFrameBytes);
        return message == null ? null : decode(message, maxFrameBytes);
    }

    /**
     * Reads one length-prefixed frame without decoding its body.
     *
     * @param input         source stream
     * @param maxFrameBytes maximum accepted message size
     * @return raw message bytes, or {@code null} on a clean end of stream
     * @throws IOException when the stream is truncated or the length prefix is invalid
     */
    public static byte[] readFrameBytes(DataInputStream input, int maxFrameBytes) throws IOException {
        Objects.requireNonNull(input, "input must not be null");
        if (maxFrameBytes <= 0) {
            throw new WireFormatException("maxFrameBytes must be positive");
        }
        int first = input.read();
        if (first < 0) {
            return null;
        }
        int second = input.read();
        int third = input.read();
        int fourth = input.read();
        if (second < 0 || third < 0 || fourth < 0) {
            throw new WireFormatException("truncated frame length prefix");
        }
        int length = (first << 24) | (second << 16) | (third << 8) | fourth;
        if (length <= 0 || length > maxFrameBytes) {
            throw new WireFormatException("invalid frame length " + length);
        }
        byte[] message = new byte[length];
        try {
            input.readFully(message);
        } catch (EOFException e) {
            throw new WireFormatException("truncated frame body", e);
        }
        return message;
    }

    /**
     * Returns the encoded size without checking a configured frame limit.
     *
     * @param event event to measure
     * @return message byte count
     */
    public static int encodedSize(SensorEvent event) {
        return encode(event).length;
    }

    private static String decodeUtf8(byte[] bytes) throws WireFormatException {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new WireFormatException("device id is not valid UTF-8", e);
        }
    }
}
