package com.chronostream.log;

/**
 * Summary of one retention pass.
 *
 * @param removedSegments number of sealed segments deleted
 * @param removedRecords  number of records in the deleted segments
 * @param removedBytes    encoded data bytes deleted, excluding sparse indexes
 * @param startOffset     first global offset still readable after pruning
 * @param endOffset       end offset of the log after pruning
 */
public record PruneResult(
        int removedSegments,
        long removedRecords,
        long removedBytes,
        long startOffset,
        long endOffset) {

    /**
     * Validates the summary.
     */
    public PruneResult {
        if (removedSegments < 0 || removedRecords < 0 || removedBytes < 0) {
            throw new IllegalArgumentException("removed values must be non-negative");
        }
        if (startOffset < 0 || endOffset < startOffset) {
            throw new IllegalArgumentException("invalid offsets");
        }
    }

    /**
     * Returns whether this pass removed anything.
     *
     * @return {@code true} when at least one segment was deleted
     */
    public boolean changed() {
        return removedSegments > 0;
    }
}
