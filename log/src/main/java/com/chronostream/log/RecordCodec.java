package com.chronostream.log;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.zip.CRC32;

/**
 * Binary encoding for log records.
 *
 * <p>Layout, all integers big-endian:</p>
 * <pre>
 * [bodyLength:i32] [timestamp:i64] [deviceIdLength:u16] [deviceIdUtf8] [payload] [crc32:i32]
 * </pre>
 *
 * <p>CRC32 covers the body: timestamp, device id length, device id and payload.
 * The length prefix and the CRC itself are not covered. The length prefix is
 * validated against bounds before any allocation, so a corrupt length cannot
 * cause an unbounded allocation.</p>
 */
final class RecordCodec {

    static final int LENGTH_BYTES = Integer.BYTES;
    static final int CRC_BYTES = Integer.BYTES;
    static final int BODY_FIXED_BYTES = Long.BYTES + Short.BYTES;
    static final int MIN_BODY_BYTES = BODY_FIXED_BYTES + 1;
    static final int MAX_DEVICE_ID_BYTES = 0xFFFF;

    private static final int TIMESTAMP_OFFSET = LENGTH_BYTES;
    private static final int DEVICE_LENGTH_OFFSET = TIMESTAMP_OFFSET + Long.BYTES;
    private static final int DEVICE_BYTES_OFFSET = DEVICE_LENGTH_OFFSET + Short.BYTES;

    private RecordCodec() {
    }

    /**
     * A record decoded from memory.
     *
     * @param timestampMillis event time
     * @param deviceId        emitting device
     * @param payload         copied payload bytes
     * @param totalBytes      total encoded record size
     */
    record Decoded(long timestampMillis, String deviceId, byte[] payload, int totalBytes) {
    }

    /**
     * Encodes one record, validating all caller-supplied fields.
     *
     * @param timestampMillis    non-negative event time
     * @param deviceId           non-blank device id
     * @param payload            encoded measurements
     * @param maxRecordSizeBytes configured maximum total record size
     * @return encoded record
     * @throws IllegalArgumentException when an input or the resulting size is invalid
     */
    static byte[] encode(long timestampMillis, String deviceId, byte[] payload, int maxRecordSizeBytes) {
        if (timestampMillis < 0) {
            throw new IllegalArgumentException("timestampMillis must be non-negative, got " + timestampMillis);
        }
        if (deviceId == null || deviceId.isBlank()) {
            throw new IllegalArgumentException("deviceId must not be blank");
        }
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }

        byte[] deviceBytes = deviceId.getBytes(StandardCharsets.UTF_8);
        if (deviceBytes.length == 0 || deviceBytes.length > MAX_DEVICE_ID_BYTES) {
            throw new IllegalArgumentException(
                    "deviceId must encode to 1.." + MAX_DEVICE_ID_BYTES + " UTF-8 bytes, got "
                            + deviceBytes.length);
        }

        long bodyLength = (long) BODY_FIXED_BYTES + deviceBytes.length + payload.length;
        long totalLength = LENGTH_BYTES + bodyLength + CRC_BYTES;
        if (totalLength > maxRecordSizeBytes) {
            throw new IllegalArgumentException(
                    "encoded record size " + totalLength + " exceeds maximum " + maxRecordSizeBytes);
        }
        if (totalLength > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("encoded record too large: " + totalLength);
        }

        byte[] bytes = new byte[(int) totalLength];
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        buffer.putInt((int) bodyLength);
        buffer.putLong(timestampMillis);
        buffer.putShort((short) deviceBytes.length);
        buffer.put(deviceBytes);
        buffer.put(payload);
        buffer.putInt(crc32(bytes, LENGTH_BYTES, (int) bodyLength));
        return bytes;
    }

    /**
     * Decodes and validates a complete record.
     *
     * @param bytes              encoded record
     * @param maxRecordSizeBytes configured maximum total record size
     * @return decoded record
     * @throws CorruptLogException when the record is malformed or fails its CRC
     */
    static Decoded decode(byte[] bytes, int maxRecordSizeBytes) throws CorruptLogException {
        if (bytes.length < LENGTH_BYTES + MIN_BODY_BYTES + CRC_BYTES) {
            throw new CorruptLogException("record too short: " + bytes.length + " bytes");
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        int bodyLength = buffer.getInt(0);
        if (bodyLength < MIN_BODY_BYTES || bodyLength > maxRecordSizeBytes - LENGTH_BYTES - CRC_BYTES) {
            throw new CorruptLogException("invalid record body length " + bodyLength);
        }
        long expectedTotal = (long) LENGTH_BYTES + bodyLength + CRC_BYTES;
        if (bytes.length != expectedTotal) {
            throw new CorruptLogException(
                    "record length mismatch: header says " + expectedTotal + ", buffer has " + bytes.length);
        }

        int storedCrc = buffer.getInt(bytes.length - CRC_BYTES);
        int actualCrc = crc32(bytes, LENGTH_BYTES, bodyLength);
        if (storedCrc != actualCrc) {
            throw new CorruptLogException("CRC mismatch: stored " + storedCrc + ", computed " + actualCrc);
        }

        long timestampMillis = buffer.getLong(TIMESTAMP_OFFSET);
        if (timestampMillis < 0) {
            throw new CorruptLogException("negative record timestamp " + timestampMillis);
        }
        int deviceLength = Short.toUnsignedInt(buffer.getShort(DEVICE_LENGTH_OFFSET));
        if (deviceLength == 0 || deviceLength > bodyLength - BODY_FIXED_BYTES) {
            throw new CorruptLogException("invalid device id length " + deviceLength);
        }

        byte[] deviceBytes = Arrays.copyOfRange(bytes, DEVICE_BYTES_OFFSET, DEVICE_BYTES_OFFSET + deviceLength);
        String deviceId = decodeUtf8(deviceBytes);
        if (deviceId.isBlank()) {
            throw new CorruptLogException("blank device id");
        }
        int payloadOffset = DEVICE_BYTES_OFFSET + deviceLength;
        int payloadLength = bodyLength - BODY_FIXED_BYTES - deviceLength;
        byte[] payload = Arrays.copyOfRange(bytes, payloadOffset, payloadOffset + payloadLength);
        return new Decoded(timestampMillis, deviceId, payload, bytes.length);
    }

    /**
     * Reads and decodes the record starting at a file position.
     *
     * @param channel            open segment channel
     * @param position           byte position of the record
     * @param maxRecordSizeBytes configured maximum total record size
     * @return decoded record
     * @throws IOException        on I/O failure
     * @throws CorruptLogException when the record is malformed
     */
    static Decoded readAt(FileChannel channel, long position, int maxRecordSizeBytes) throws IOException {
        ByteBuffer header = ByteBuffer.allocate(LENGTH_BYTES).order(ByteOrder.BIG_ENDIAN);
        try {
            readFully(channel, header, position);
        } catch (EOFException e) {
            throw new CorruptLogException("truncated record header at offset " + position, e);
        }
        int bodyLength = header.getInt(0);
        if (bodyLength < MIN_BODY_BYTES || bodyLength > maxRecordSizeBytes - LENGTH_BYTES - CRC_BYTES) {
            throw new CorruptLogException("invalid record body length " + bodyLength + " at offset " + position);
        }
        int totalLength = LENGTH_BYTES + bodyLength + CRC_BYTES;
        ByteBuffer record = ByteBuffer.allocate(totalLength).order(ByteOrder.BIG_ENDIAN);
        try {
            readFully(channel, record, position);
        } catch (EOFException e) {
            throw new CorruptLogException("truncated record at offset " + position, e);
        }
        return decode(record.array(), maxRecordSizeBytes);
    }

    /**
     * Reads exactly {@code buffer.remaining()} bytes at an absolute position.
     *
     * @param channel  channel to read
     * @param buffer   destination
     * @param position absolute file position
     * @throws IOException when the file ends early or the read fails
     */
    static void readFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
        long cursor = position;
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, cursor);
            if (read < 0) {
                throw new EOFException("unexpected end of file at position " + cursor);
            }
            cursor += read;
        }
    }

    /**
     * Writes exactly {@code buffer.remaining()} bytes at an absolute position.
     *
     * @param channel  channel to write
     * @param buffer   source
     * @param position absolute file position
     * @throws IOException when the write fails
     */
    static void writeFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
        long cursor = position;
        while (buffer.hasRemaining()) {
            int written = channel.write(buffer, cursor);
            if (written < 0) {
                throw new IOException("write returned -1 at position " + cursor);
            }
            cursor += written;
        }
    }

    private static int crc32(byte[] bytes, int offset, int length) {
        CRC32 crc = new CRC32();
        crc.update(bytes, offset, length);
        return (int) crc.getValue();
    }

    private static String decodeUtf8(byte[] bytes) throws CorruptLogException {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new CorruptLogException("device id is not valid UTF-8", e);
        }
    }
}
