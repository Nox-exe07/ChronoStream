package com.chronostream.log;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * One fixed-size (or tail) file of the append-only log.
 *
 * <p>A segment owns its data file and a derived sparse index file. The index is
 * never trusted blindly: it is rebuilt by scanning the data file whenever the
 * segment is opened, which also detects and truncates a torn tail. Sealed
 * segments close their write channels and are reopened read-only on demand, so
 * the number of open file handles stays bounded no matter how many segments the
 * log has.</p>
 */
final class Segment implements Closeable {

    static final String DATA_PREFIX = "segment-";
    static final String DATA_SUFFIX = ".log";
    static final String INDEX_SUFFIX = ".idx";

    private int segmentIndex;
    private final long baseOffset;
    private final Path dataPath;
    private final Path indexPath;
    private final LogConfig config;

    private FileChannel dataChannel;
    private FileChannel indexChannel;

    private long size;
    private long recordCount;
    private long minTimestamp = -1;
    private long maxTimestamp = -1;
    private List<SparseIndexEntry> indexEntries = List.of();
    private long lastIndexedPosition = -1;
    private long indexFileSize;

    private Segment(int segmentIndex, long baseOffset, Path dataPath, Path indexPath, LogConfig config) {
        this.segmentIndex = segmentIndex;
        this.baseOffset = baseOffset;
        this.dataPath = dataPath;
        this.indexPath = indexPath;
        this.config = config;
    }

    /**
     * Opens or creates a segment and recovers its contents.
     *
     * @param directory   log directory
     * @param index       segment ordinal
     * @param baseOffset  global offset of the first byte
     * @param config      log configuration
     * @param lastSegment whether this is the newest segment, allowed to have a torn tail
     * @return recovered segment
     * @throws IOException when the segment is corrupt or cannot be opened
     */
    static Segment open(Path directory, int index, long baseOffset, LogConfig config, boolean lastSegment)
            throws IOException {
        Path dataPath = directory.resolve(dataFileName(baseOffset));
        Path indexPath = directory.resolve(indexFileName(baseOffset));
        FileChannel channel = FileChannel.open(
                dataPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE);

        Segment segment = new Segment(index, baseOffset, dataPath, indexPath, config);
        segment.dataChannel = channel;
        try {
            segment.load(lastSegment);
            return segment;
        } catch (IOException | RuntimeException e) {
            segment.closeChannelsQuietly();
            throw e;
        }
    }

    private void load(boolean lastSegment) throws IOException {
        long fileSize = dataChannel.size();
        List<SparseIndexEntry> entries = new ArrayList<>();
        long position = 0;
        long count = 0;
        long min = -1;
        long max = -1;
        long lastIndexed = -1;

        while (position < fileSize) {
            String problem;
            long remaining = fileSize - position;
            if (remaining < RecordCodec.LENGTH_BYTES) {
                problem = "incomplete length header";
            } else {
                ByteBuffer header = ByteBuffer.allocate(RecordCodec.LENGTH_BYTES).order(ByteOrder.BIG_ENDIAN);
                RecordCodec.readFully(dataChannel, header, position);
                int bodyLength = header.getInt(0);
                long totalLength = (long) RecordCodec.LENGTH_BYTES + bodyLength + RecordCodec.CRC_BYTES;
                if (bodyLength < RecordCodec.MIN_BODY_BYTES
                        || bodyLength > config.maxRecordSizeBytes()
                                - RecordCodec.LENGTH_BYTES - RecordCodec.CRC_BYTES
                        || totalLength > remaining) {
                    problem = "invalid record length " + bodyLength;
                } else {
                    ByteBuffer record = ByteBuffer.allocate((int) totalLength).order(ByteOrder.BIG_ENDIAN);
                    RecordCodec.readFully(dataChannel, record, position);
                    try {
                        RecordCodec.Decoded decoded =
                                RecordCodec.decode(record.array(), config.maxRecordSizeBytes());
                        if (entries.isEmpty() || position - lastIndexed >= config.indexIntervalBytes()) {
                            entries.add(new SparseIndexEntry(position, decoded.timestampMillis()));
                            lastIndexed = position;
                        }
                        count++;
                        if (min < 0 || decoded.timestampMillis() < min) {
                            min = decoded.timestampMillis();
                        }
                        if (max < 0 || decoded.timestampMillis() > max) {
                            max = decoded.timestampMillis();
                        }
                        position += totalLength;
                        continue;
                    } catch (CorruptLogException e) {
                        problem = e.getMessage();
                    }
                }
            }

            if (!lastSegment) {
                throw new CorruptLogException(
                        "corrupt sealed segment " + dataPath + " at byte " + position + ": " + problem);
            }
            break;
        }

        this.size = position;
        if (fileSize != position) {
            if (!lastSegment) {
                throw new CorruptLogException("unexpected trailing bytes in sealed segment " + dataPath);
            }
            dataChannel.truncate(position);
        }

        this.recordCount = count;
        this.minTimestamp = count == 0 ? -1 : min;
        this.maxTimestamp = count == 0 ? -1 : max;
        this.indexEntries = List.copyOf(entries);
        this.lastIndexedPosition = lastIndexed;
        rewriteIndex();
    }

    private void rewriteIndex() throws IOException {
        if (indexChannel != null) {
            indexChannel.close();
        }
        indexChannel = FileChannel.open(
                indexPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING);
        long position = 0;
        for (SparseIndexEntry entry : indexEntries) {
            ByteBuffer buffer = ByteBuffer.allocate(16).order(ByteOrder.BIG_ENDIAN);
            buffer.putLong(entry.position());
            buffer.putLong(entry.timestampMillis());
            buffer.flip();
            RecordCodec.writeFully(indexChannel, buffer, position);
            position += 16;
        }
        indexFileSize = position;
        indexChannel.position(position);
    }

    /**
     * Appends a pre-encoded record.
     *
     * @param timestampMillis event time stored in the record
     * @param encodedRecord   encoded record bytes
     * @return byte position within this segment
     * @throws IOException when writing fails; the file is truncated back on a partial write
     */
    long append(long timestampMillis, byte[] encodedRecord) throws IOException {
        if (dataChannel == null) {
            throw new IllegalStateException("segment is sealed");
        }
        if (size + encodedRecord.length > config.segmentSizeBytes()) {
            throw new IllegalStateException(
                    "record of " + encodedRecord.length + " bytes does not fit in segment " + segmentIndex);
        }
        long position = size;
        try {
            RecordCodec.writeFully(dataChannel, ByteBuffer.wrap(encodedRecord), position);
        } catch (IOException e) {
            try {
                dataChannel.truncate(position);
            } catch (IOException truncateFailure) {
                e.addSuppressed(truncateFailure);
            }
            throw e;
        }
        size = position + encodedRecord.length;
        recordCount++;
        if (minTimestamp < 0 || timestampMillis < minTimestamp) {
            minTimestamp = timestampMillis;
        }
        if (maxTimestamp < 0 || timestampMillis > maxTimestamp) {
            maxTimestamp = timestampMillis;
        }
        if (indexEntries.isEmpty() || position - lastIndexedPosition >= config.indexIntervalBytes()) {
            SparseIndexEntry entry = new SparseIndexEntry(position, timestampMillis);
            indexEntries = new ArrayList<>(indexEntries);
            indexEntries.add(entry);
            lastIndexedPosition = position;
            appendIndexEntry(entry);
        }
        if (config.fsyncOnAppend()) {
            flush();
        }
        return position;
    }

    private void appendIndexEntry(SparseIndexEntry entry) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(16).order(ByteOrder.BIG_ENDIAN);
        buffer.putLong(entry.position());
        buffer.putLong(entry.timestampMillis());
        buffer.flip();
        RecordCodec.writeFully(indexChannel, buffer, indexFileSize);
        indexFileSize += 16;
    }

    /**
     * Reads every record in this segment.
     *
     * @return records in append order
     * @throws IOException on I/O or corruption
     */
    List<LogRecord> readAll() throws IOException {
        return readRecords(0, Long.MIN_VALUE);
    }

    /**
     * Reads records at or after a local byte position and a global offset.
     *
     * @param localOffset       approximate byte position within the segment
     * @param minimumGlobalOffset first global offset to include
     * @return matching records
     * @throws IOException on I/O or corruption
     */
    List<LogRecord> readFrom(long localOffset, long minimumGlobalOffset) throws IOException {
        long start = 0;
        for (int i = indexEntries.size() - 1; i >= 0; i--) {
            SparseIndexEntry entry = indexEntries.get(i);
            if (entry.position() <= localOffset) {
                start = entry.position();
                break;
            }
        }
        return readRecords(start, minimumGlobalOffset);
    }

    private List<LogRecord> readRecords(long startPosition, long minimumGlobalOffset) throws IOException {
        FileChannel channel = dataChannel;
        boolean borrowed = false;
        if (channel == null) {
            channel = FileChannel.open(dataPath, StandardOpenOption.READ);
            borrowed = true;
        }
        try {
            List<LogRecord> records = new ArrayList<>();
            long position = startPosition;
            while (position < size) {
                RecordCodec.Decoded decoded =
                        RecordCodec.readAt(channel, position, config.maxRecordSizeBytes());
                long globalOffset = baseOffset + position;
                if (globalOffset >= minimumGlobalOffset) {
                    records.add(new LogRecord(
                            globalOffset,
                            decoded.timestampMillis(),
                            decoded.deviceId(),
                            decoded.payload()));
                }
                position += decoded.totalBytes();
            }
            return records;
        } finally {
            if (borrowed) {
                channel.close();
            }
        }
    }

    /**
     * Forces buffered data and index entries to stable storage.
     *
     * @throws IOException on I/O failure
     */
    void flush() throws IOException {
        if (dataChannel != null) {
            dataChannel.force(false);
        }
        if (indexChannel != null) {
            indexChannel.force(false);
        }
    }

    /**
     * Flushes and closes the segment's write channels. Index metadata remains in
     * memory for reads and statistics.
     *
     * @throws IOException on I/O failure
     */
    void seal() throws IOException {
        if (dataChannel == null && indexChannel == null) {
            return;
        }
        try {
            flush();
        } finally {
            closeChannelsQuietly();
        }
    }

    @Override
    public void close() throws IOException {
        seal();
    }

    private void closeChannelsQuietly() {
        if (dataChannel != null) {
            try {
                dataChannel.close();
            } catch (IOException ignored) {
                // Closing is best-effort; the original failure is more useful.
            }
            dataChannel = null;
        }
        if (indexChannel != null) {
            try {
                indexChannel.close();
            } catch (IOException ignored) {
                // Closing is best-effort; the original failure is more useful.
            }
            indexChannel = null;
        }
    }

    int segmentIndex() {
        return segmentIndex;
    }

    void reindex(int index) {
        if (index < 0) {
            throw new IllegalArgumentException("segment index must be non-negative");
        }
        this.segmentIndex = index;
    }

    long baseOffset() {
        return baseOffset;
    }

    long size() {
        return size;
    }

    long recordCount() {
        return recordCount;
    }

    long minTimestamp() {
        return minTimestamp;
    }

    long maxTimestamp() {
        return maxTimestamp;
    }

    boolean isEmpty() {
        return recordCount == 0;
    }

    long endOffset() {
        return baseOffset + size;
    }

    SegmentInfo info() {
        return new SegmentInfo(
                segmentIndex,
                baseOffset,
                size,
                recordCount,
                minTimestamp,
                maxTimestamp,
                indexEntries.size());
    }

    Path dataPath() {
        return dataPath;
    }

    Path indexPath() {
        return indexPath;
    }

    void deleteFiles() throws IOException {
        closeChannelsQuietly();
        Files.deleteIfExists(dataPath);
        Files.deleteIfExists(indexPath);
    }

    static String dataFileName(long baseOffset) {
        return String.format(Locale.ROOT, DATA_PREFIX + "%020d" + DATA_SUFFIX, baseOffset);
    }

    static String indexFileName(long baseOffset) {
        return String.format(Locale.ROOT, DATA_PREFIX + "%020d" + INDEX_SUFFIX, baseOffset);
    }
}

/**
 * One sparse index entry: a record position and its event timestamp.
 *
 * @param position        byte position within the segment
 * @param timestampMillis event timestamp of the indexed record
 */
record SparseIndexEntry(long position, long timestampMillis) {

    SparseIndexEntry {
        if (position < 0) {
            throw new IllegalArgumentException("position must be non-negative");
        }
        if (timestampMillis < 0) {
            throw new IllegalArgumentException("timestampMillis must be non-negative");
        }
    }
}
