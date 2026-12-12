package com.chronostream.log;

import com.chronostream.core.codec.SensorEventCodec;
import com.chronostream.core.event.SensorEvent;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Append-only, segmented, crash-recoverable event log.
 *
 * <p>Records are stored in files named after their starting global byte offset.
 * Each record is {@code [length][timestamp][deviceId][payload][crc32]}. A sparse
 * index (one entry per configured number of bytes) is maintained next to every
 * segment. On open the data file is authoritative: it is scanned, CRC-checked,
 * indexed, and a torn tail in the newest segment is truncated.</p>
 *
 * <p>All public methods are synchronized. This is deliberate for the first
 * phase: appends are serialized while reads observe a consistent snapshot.
 * Higher-throughput readers can be added later without changing the on-disk
 * format.</p>
 *
 * <p>This class stores raw payload bytes; typed events are converted through
 * {@link #append(SensorEvent)} and {@link LogRecord#toSensorEvent()}.</p>
 */
public final class SegmentedLog implements Closeable {

    private static final Pattern DATA_FILE_PATTERN = Pattern.compile("^segment-(\\d{20})\\.log$");

    private final Path directory;
    private final LogConfig config;
    private final List<Segment> segments;
    private boolean closed;

    private SegmentedLog(Path directory, LogConfig config, List<Segment> segments) {
        this.directory = directory;
        this.config = config;
        this.segments = segments;
    }

    /**
     * Opens a log with {@linkplain LogConfig#defaults() default configuration}.
     *
     * @param directory log directory, created when absent
     * @return recovered log
     * @throws IOException when the directory cannot be read or existing data is corrupt
     */
    public static SegmentedLog open(Path directory) throws IOException {
        return open(directory, LogConfig.defaults());
    }

    /**
     * Opens or creates a segmented log, recovering existing segments.
     *
     * @param directory log directory, created when absent
     * @param config    log configuration
     * @return recovered log
     * @throws IOException when the directory cannot be read or a sealed segment is corrupt
     */
    public static SegmentedLog open(Path directory, LogConfig config) throws IOException {
        Objects.requireNonNull(directory, "directory must not be null");
        Objects.requireNonNull(config, "config must not be null");
        Files.createDirectories(directory);

        List<SegmentFile> files = listSegmentFiles(directory);
        deleteTrailingEmptySegments(directory, files);

        List<Segment> opened = new ArrayList<>();
        try {
            if (files.isEmpty()) {
                opened.add(Segment.open(directory, 0, 0L, config, true));
            } else {
                for (int i = 0; i < files.size(); i++) {
                    SegmentFile file = files.get(i);
                    boolean last = i == files.size() - 1;
                    opened.add(Segment.open(directory, i, file.baseOffset(), config, last));
                }
                for (int i = 1; i < opened.size(); i++) {
                    Segment previous = opened.get(i - 1);
                    Segment current = opened.get(i);
                    if (current.baseOffset() != previous.endOffset()) {
                        throw new CorruptLogException(
                                "segment " + current.segmentIndex() + " starts at " + current.baseOffset()
                                        + " but previous segment ends at " + previous.endOffset());
                    }
                }
                for (int i = 0; i < opened.size() - 1; i++) {
                    opened.get(i).seal();
                }
            }
            return new SegmentedLog(directory, config, opened);
        } catch (IOException | RuntimeException e) {
            for (Segment segment : opened) {
                try {
                    segment.close();
                } catch (IOException suppressed) {
                    e.addSuppressed(suppressed);
                }
            }
            throw e;
        }
    }

    private static List<SegmentFile> listSegmentFiles(Path directory) throws IOException {
        List<SegmentFile> files = new ArrayList<>();
        try (Stream<Path> stream = Files.list(directory)) {
            for (Path path : stream.filter(Files::isRegularFile).toList()) {
                String name = path.getFileName().toString();
                if (!name.startsWith(Segment.DATA_PREFIX) || !name.endsWith(Segment.DATA_SUFFIX)) {
                    continue;
                }
                Matcher matcher = DATA_FILE_PATTERN.matcher(name);
                if (!matcher.matches()) {
                    throw new CorruptLogException("unrecognized segment file name '" + name + "'");
                }
                long baseOffset;
                try {
                    baseOffset = Long.parseLong(matcher.group(1));
                } catch (NumberFormatException e) {
                    throw new CorruptLogException("invalid segment base offset in '" + name + "'", e);
                }
                files.add(new SegmentFile(baseOffset, path));
            }
        }
        files.sort(Comparator.comparingLong(SegmentFile::baseOffset));
        for (int i = 1; i < files.size(); i++) {
            if (files.get(i).baseOffset() == files.get(i - 1).baseOffset()) {
                throw new CorruptLogException("duplicate segment base offset " + files.get(i).baseOffset());
            }
        }
        return files;
    }

    private static void deleteTrailingEmptySegments(Path directory, List<SegmentFile> files) throws IOException {
        while (files.size() > 1) {
            SegmentFile last = files.get(files.size() - 1);
            if (Files.size(last.path()) != 0) {
                return;
            }
            Files.delete(last.path());
            Files.deleteIfExists(directory.resolve(Segment.indexFileName(last.baseOffset())));
            files.remove(files.size() - 1);
        }
    }

    /**
     * Appends a typed sensor event.
     *
     * @param event event to append
     * @return global byte offset of the appended record
     * @throws IOException when the record cannot be written
     */
    public synchronized long append(SensorEvent event) throws IOException {
        Objects.requireNonNull(event, "event must not be null");
        return append(event.deviceId(), event.timestampMillis(), SensorEventCodec.encode(event));
    }

    /**
     * Appends one raw record.
     *
     * @param deviceId        non-blank device identifier
     * @param timestampMillis non-negative event time
     * @param payload         encoded measurements
     * @return global byte offset of the appended record
     * @throws IOException              when the record cannot be written
     * @throws IllegalArgumentException when an input is invalid or too large
     */
    public synchronized long append(String deviceId, long timestampMillis, byte[] payload) throws IOException {
        ensureOpen();
        byte[] record = RecordCodec.encode(timestampMillis, deviceId, payload, config.maxRecordSizeBytes());

        Segment current = segments.get(segments.size() - 1);
        if (!current.isEmpty() && current.size() + record.length > config.segmentSizeBytes()) {
            roll(current);
            current = segments.get(segments.size() - 1);
        }
        long position = current.append(timestampMillis, record);
        return current.baseOffset() + position;
    }

    private void roll(Segment current) throws IOException {
        current.flush();
        long newBaseOffset = current.endOffset();
        Segment fresh = Segment.open(directory, segments.size(), newBaseOffset, config, true);
        segments.add(fresh);
        current.seal();
    }

    /**
     * Deletes sealed segments that exceed the configured age or size limits.
     *
     * <p>Age is relative to the newest event timestamp in the log. The active
     * segment is always retained, so a single oversized segment can exceed a
     * size limit. Removed segments disappear from the log and their data and
     * sparse index files are deleted; the start offset advances.</p>
     *
     * @param retention retention policy
     * @return summary of the pass
     * @throws IOException when a removed segment cannot be closed or deleted
     */
    public synchronized PruneResult prune(LogRetention retention) throws IOException {
        ensureOpen();
        Objects.requireNonNull(retention, "retention must not be null");
        if (!retention.enabled() || segments.size() <= 1) {
            return new PruneResult(0, 0, 0, startOffset(), endOffset());
        }

        long newestTimestamp = -1L;
        long totalBytes = 0L;
        for (Segment segment : segments) {
            newestTimestamp = Math.max(newestTimestamp, segment.maxTimestamp());
            totalBytes += segment.size();
        }

        long maxAgeMillis = retention.maxAgeMillis();
        long cutoff = maxAgeMillis > 0L
                ? (maxAgeMillis > newestTimestamp ? -1L : newestTimestamp - maxAgeMillis)
                : -1L;

        int removable = 0;
        long removedRecords = 0L;
        long removedBytes = 0L;
        while (segments.size() - removable > 1) {
            Segment oldest = segments.get(removable);
            boolean tooOld = maxAgeMillis > 0L
                    && oldest.maxTimestamp() >= 0L
                    && oldest.maxTimestamp() < cutoff;
            boolean tooLarge = retention.maxBytes() > 0L
                    && totalBytes - removedBytes > retention.maxBytes();
            if (!tooOld && !tooLarge) {
                break;
            }
            removedRecords += oldest.recordCount();
            removedBytes += oldest.size();
            removable++;
        }

        if (removable == 0) {
            return new PruneResult(0, 0, 0, startOffset(), endOffset());
        }

        List<Segment> removed = new ArrayList<>(segments.subList(0, removable));
        for (Segment segment : removed) {
            segment.close();
            segment.deleteFiles();
        }
        segments.subList(0, removable).clear();
        for (int i = 0; i < segments.size(); i++) {
            segments.get(i).reindex(i);
        }
        return new PruneResult(
                removable, removedRecords, removedBytes, startOffset(), endOffset());
    }

    /**
     * Reads every record in append order.
     *
     * @return immutable list of records
     * @throws IOException on I/O or corruption
     */
    public synchronized List<LogRecord> readAll() throws IOException {
        ensureOpen();
        List<LogRecord> records = new ArrayList<>();
        for (Segment segment : segments) {
            records.addAll(segment.readAll());
        }
        return List.copyOf(records);
    }

    /**
     * Reads records starting at a global offset.
     *
     * @param offset global offset returned by {@link #append}, or {@link #endOffset()}
     * @return records whose offset is at least {@code offset}
     * @throws IOException              on I/O or corruption
     * @throws IllegalArgumentException when {@code offset} is outside the log
     */
    public synchronized List<LogRecord> readFrom(long offset) throws IOException {
        ensureOpen();
        if (offset < startOffset() || offset > endOffset()) {
            throw new IllegalArgumentException(
                    "offset " + offset + " outside [" + startOffset() + ", " + endOffset() + "]");
        }
        if (offset == endOffset()) {
            return List.of();
        }
        Segment target = null;
        for (Segment segment : segments) {
            if (offset >= segment.baseOffset() && offset < segment.endOffset()) {
                target = segment;
                break;
            }
        }
        if (target == null) {
            throw new IllegalStateException("no segment contains offset " + offset);
        }

        List<LogRecord> records = new ArrayList<>(
                target.readFrom(offset - target.baseOffset(), offset));
        boolean afterTarget = false;
        for (Segment segment : segments) {
            if (segment == target) {
                afterTarget = true;
                continue;
            }
            if (afterTarget) {
                records.addAll(segment.readAll());
            }
        }
        return List.copyOf(records);
    }

    /**
     * Reads records whose event timestamps fall in {@code [fromMillisInclusive, toMillisExclusive)}.
     *
     * <p>The method is exact even when events are out of order: sparse index
     * entries are used for offset seeks, while time ranges filter every record
     * in candidate segments. Segment timestamp bounds skip segments that cannot
     * contribute.</p>
     *
     * @param fromMillisInclusive lower bound, inclusive
     * @param toMillisExclusive   upper bound, exclusive
     * @return matching records in append order
     * @throws IOException              on I/O or corruption
     * @throws IllegalArgumentException when the range is negative or inverted
     */
    public synchronized List<LogRecord> readRange(long fromMillisInclusive, long toMillisExclusive)
            throws IOException {
        ensureOpen();
        if (fromMillisInclusive < 0 || toMillisExclusive < 0) {
            throw new IllegalArgumentException("time range bounds must be non-negative");
        }
        if (toMillisExclusive < fromMillisInclusive) {
            throw new IllegalArgumentException("toMillisExclusive must be >= fromMillisInclusive");
        }
        if (fromMillisInclusive == toMillisExclusive) {
            return List.of();
        }

        List<LogRecord> records = new ArrayList<>();
        for (Segment segment : segments) {
            if (segment.isEmpty()
                    || segment.maxTimestamp() < fromMillisInclusive
                    || segment.minTimestamp() >= toMillisExclusive) {
                continue;
            }
            for (LogRecord record : segment.readAll()) {
                if (record.timestampMillis() >= fromMillisInclusive
                        && record.timestampMillis() < toMillisExclusive) {
                    records.add(record);
                }
            }
        }
        return List.copyOf(records);
    }

    /**
     * Returns metadata for every segment, in order.
     *
     * @return immutable segment snapshots
     */
    public synchronized List<SegmentInfo> segments() {
        ensureOpen();
        return segments.stream().map(Segment::info).toList();
    }

    /**
     * Returns the number of valid records.
     *
     * @return record count
     */
    public synchronized long recordCount() {
        ensureOpen();
        long count = 0;
        for (Segment segment : segments) {
            count += segment.recordCount();
        }
        return count;
    }

    /**
     * Returns the global offset of the first byte.
     *
     * @return start offset, normally {@code 0}
     */
    public synchronized long startOffset() {
        ensureOpen();
        return segments.isEmpty() ? 0L : segments.get(0).baseOffset();
    }

    /**
     * Returns the global offset immediately after the last record.
     *
     * @return end offset
     */
    public synchronized long endOffset() {
        ensureOpen();
        return segments.isEmpty() ? 0L : segments.get(segments.size() - 1).endOffset();
    }

    /**
     * Forces the active segment's data and index to stable storage.
     *
     * @throws IOException on I/O failure
     */
    public synchronized void flush() throws IOException {
        ensureOpen();
        segments.get(segments.size() - 1).flush();
    }

    /**
     * Flushes and closes all segments. Calling close twice is safe.
     *
     * @throws IOException when a segment cannot be flushed or closed
     */
    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        IOException failure = null;
        for (Segment segment : segments) {
            try {
                segment.close();
            } catch (IOException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        closed = true;
        if (failure != null) {
            throw failure;
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("log is closed");
        }
    }

    /**
     * A discovered data file and its base offset.
     *
     * @param baseOffset parsed from the file name
     * @param path       data file path
     */
    private record SegmentFile(long baseOffset, Path path) {
    }
}
