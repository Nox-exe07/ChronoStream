package com.chronostream.log;

/**
 * Tuning parameters for {@link SegmentedLog}.
 *
 * @param segmentSizeBytes   maximum size of one segment file; a new segment is
 *                           started when the next record would overflow it
 * @param indexIntervalBytes distance in bytes between sparse index entries
 * @param maxRecordSizeBytes maximum encoded record size, including header and CRC
 * @param fsyncOnAppend      when {@code true}, every append forces data and index
 *                           to stable storage before returning
 */
public record LogConfig(int segmentSizeBytes, int indexIntervalBytes, int maxRecordSizeBytes, boolean fsyncOnAppend) {

    /** Default segment size: 64 MiB. */
    public static final int DEFAULT_SEGMENT_SIZE_BYTES = 64 * 1024 * 1024;

    /** Default sparse index interval: one entry per 4 KiB. */
    public static final int DEFAULT_INDEX_INTERVAL_BYTES = 4 * 1024;

    /** Default maximum encoded record size: 16 MiB. */
    public static final int DEFAULT_MAX_RECORD_SIZE_BYTES = 16 * 1024 * 1024;

    /** Smallest accepted segment size. Small values are useful in tests. */
    public static final int MIN_SEGMENT_SIZE_BYTES = 256;

    /** Smallest accepted sparse index interval. */
    public static final int MIN_INDEX_INTERVAL_BYTES = 16;

    /** Smallest accepted maximum record size. */
    public static final int MIN_MAX_RECORD_SIZE_BYTES = 64;

    /**
     * Validates the configuration.
     */
    public LogConfig {
        if (segmentSizeBytes < MIN_SEGMENT_SIZE_BYTES) {
            throw new IllegalArgumentException(
                    "segmentSizeBytes must be >= " + MIN_SEGMENT_SIZE_BYTES + ", got " + segmentSizeBytes);
        }
        if (indexIntervalBytes < MIN_INDEX_INTERVAL_BYTES) {
            throw new IllegalArgumentException(
                    "indexIntervalBytes must be >= " + MIN_INDEX_INTERVAL_BYTES + ", got " + indexIntervalBytes);
        }
        if (indexIntervalBytes > segmentSizeBytes) {
            throw new IllegalArgumentException("indexIntervalBytes must not exceed segmentSizeBytes");
        }
        if (maxRecordSizeBytes < MIN_MAX_RECORD_SIZE_BYTES) {
            throw new IllegalArgumentException(
                    "maxRecordSizeBytes must be >= " + MIN_MAX_RECORD_SIZE_BYTES + ", got " + maxRecordSizeBytes);
        }
        if (maxRecordSizeBytes > segmentSizeBytes) {
            throw new IllegalArgumentException(
                    "maxRecordSizeBytes (" + maxRecordSizeBytes + ") must not exceed segmentSizeBytes ("
                            + segmentSizeBytes + ")");
        }
    }

    /**
     * Returns the production defaults: 64 MiB segments, 4 KiB index interval,
     * 16 MiB maximum record, no per-append fsync.
     *
     * @return default configuration
     */
    public static LogConfig defaults() {
        return new LogConfig(
                DEFAULT_SEGMENT_SIZE_BYTES,
                DEFAULT_INDEX_INTERVAL_BYTES,
                DEFAULT_MAX_RECORD_SIZE_BYTES,
                false);
    }
}
