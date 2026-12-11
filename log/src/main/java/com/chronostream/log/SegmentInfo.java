package com.chronostream.log;

/**
 * Snapshot metadata for one log segment.
 *
 * <p>Empty segments report {@code -1} for both timestamps. Segment-level
 * timestamp bounds let time-range readers skip segments without inspecting every
 * record.</p>
 *
 * @param index              zero-based segment ordinal
 * @param baseOffset         global offset of the segment's first byte
 * @param sizeBytes          number of valid bytes in the segment
 * @param recordCount        number of valid records
 * @param minTimestampMillis smallest event time, or {@code -1} when empty
 * @param maxTimestampMillis largest event time, or {@code -1} when empty
 * @param indexEntryCount    number of sparse index entries
 */
public record SegmentInfo(
        int index,
        long baseOffset,
        long sizeBytes,
        long recordCount,
        long minTimestampMillis,
        long maxTimestampMillis,
        int indexEntryCount) {

    /**
     * Validates the snapshot.
     */
    public SegmentInfo {
        if (index < 0) {
            throw new IllegalArgumentException("index must be non-negative");
        }
        if (baseOffset < 0) {
            throw new IllegalArgumentException("baseOffset must be non-negative");
        }
        if (sizeBytes < 0) {
            throw new IllegalArgumentException("sizeBytes must be non-negative");
        }
        if (recordCount < 0) {
            throw new IllegalArgumentException("recordCount must be non-negative");
        }
        if (indexEntryCount < 0) {
            throw new IllegalArgumentException("indexEntryCount must be non-negative");
        }
        if (recordCount == 0) {
            if (minTimestampMillis != -1 || maxTimestampMillis != -1) {
                throw new IllegalArgumentException("empty segments must report -1 timestamps");
            }
        } else if (minTimestampMillis < 0 || maxTimestampMillis < minTimestampMillis) {
            throw new IllegalArgumentException("invalid timestamp bounds");
        }
    }

    /**
     * Returns whether the segment holds no records.
     *
     * @return {@code true} when {@code recordCount == 0}
     */
    public boolean isEmpty() {
        return recordCount == 0;
    }
}
