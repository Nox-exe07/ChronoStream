package com.chronostream.log;

import com.chronostream.core.event.SensorEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LogRetentionTest {

    private static final LogConfig CONFIG = new LogConfig(512, 64, 256, false);

    @TempDir
    Path directory;

    private static SensorEvent event(long timestampMillis) {
        return new SensorEvent("dev-retention", timestampMillis, Map.of("temp", 20.0));
    }

    private static long dataFileCount(Path directory) throws IOException {
        try (Stream<Path> stream = Files.list(directory)) {
            return stream
                    .filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".log"))
                    .count();
        }
    }

    private static void appendMany(SegmentedLog log, int count) throws IOException {
        for (int i = 0; i < count; i++) {
            log.append(event(i * 1_000L));
        }
    }

    @Test
    void disabledPolicyDoesNothing() throws IOException {
        try (SegmentedLog log = SegmentedLog.open(directory, CONFIG)) {
            appendMany(log, 40);
            long start = log.startOffset();
            long records = log.recordCount();

            PruneResult result = log.prune(LogRetention.disabled());

            assertFalse(result.changed());
            assertEquals(start, log.startOffset());
            assertEquals(records, log.recordCount());
            assertTrue(log.segments().size() > 1);
        }
    }

    @Test
    void ageRetentionRemovesOldSealedSegmentsAndSurvivesReopen() throws IOException {
        long removedOffset;
        long endOffset;
        long remainingRecords;
        try (SegmentedLog log = SegmentedLog.open(directory, CONFIG)) {
            appendMany(log, 40);
            assertTrue(log.segments().size() > 2);
            endOffset = log.endOffset();

            PruneResult result = log.prune(new LogRetention(Duration.ofSeconds(5), 0L));

            assertTrue(result.changed());
            assertTrue(result.removedSegments() > 0);
            assertTrue(result.removedRecords() > 0);
            assertTrue(result.removedBytes() > 0);
            assertTrue(result.startOffset() > 0);
            assertEquals(endOffset, result.endOffset());
            removedOffset = result.startOffset();
            remainingRecords = log.recordCount();
            assertTrue(remainingRecords < 40L);

            assertEquals(0, log.segments().get(0).index());
            for (int i = 0; i < log.segments().size(); i++) {
                assertEquals(i, log.segments().get(i).index());
            }
        }

        try (SegmentedLog reopened = SegmentedLog.open(directory, CONFIG)) {
            assertEquals(removedOffset, reopened.startOffset());
            assertEquals(endOffset, reopened.endOffset());
            assertEquals(remainingRecords, reopened.recordCount());
            reopened.append(event(100_000L));
            assertEquals(39_000L, reopened.readAll().get(reopened.readAll().size() - 2).timestampMillis());
            assertEquals(100_000L, reopened.readAll().get(reopened.readAll().size() - 1).timestampMillis());
        }
    }

    @Test
    void sizeRetentionKeepsTotalUnderLimitWhenPossible() throws IOException {
        try (SegmentedLog log = SegmentedLog.open(directory, CONFIG)) {
            appendMany(log, 40);
            List<SegmentInfo> before = log.segments();
            long totalBytes = before.stream().mapToLong(SegmentInfo::sizeBytes).sum();
            long limit = totalBytes / 2;

            PruneResult result = log.prune(new LogRetention(Duration.ZERO, limit));

            assertTrue(result.changed());
            assertTrue(result.removedSegments() > 0);
            assertTrue(log.segments().size() < before.size());
            long remainingBytes = log.segments().stream().mapToLong(SegmentInfo::sizeBytes).sum();
            assertTrue(remainingBytes <= limit || log.segments().size() == 1,
                    "remaining bytes=" + remainingBytes + " limit=" + limit);
            assertEquals(endOffsetOf(before), log.endOffset());
        }
    }

    @Test
    void activeSegmentIsNeverRemovedEvenWhenItExceedsTheLimit() throws IOException {
        try (SegmentedLog log = SegmentedLog.open(directory, CONFIG)) {
            appendMany(log, 40);
            int before = log.segments().size();

            PruneResult result = log.prune(new LogRetention(Duration.ZERO, 1L));

            assertTrue(result.removedSegments() > 0);
            assertEquals(1, log.segments().size());
            assertTrue(before > 1);
            assertTrue(log.segments().get(0).sizeBytes() > 1L);
            assertTrue(log.recordCount() > 0L);
        }
    }

    @Test
    void deletedSegmentsDisappearFromDisk() throws IOException {
        long before = 0L;
        try (SegmentedLog log = SegmentedLog.open(directory, CONFIG)) {
            appendMany(log, 40);
            before = log.segments().size();
            log.prune(new LogRetention(Duration.ofSeconds(5), 0L));
        }
        long after = dataFileCount(directory);
        assertTrue(after < before, "data files before=" + before + " after=" + after);
    }

    @Test
    void validatesRetentionValues() {
        assertThrows(IllegalArgumentException.class,
                () -> new LogRetention(Duration.ofMillis(-1), 0L));
        assertThrows(IllegalArgumentException.class,
                () -> new LogRetention(Duration.ZERO, -1L));
        assertFalse(new LogRetention(Duration.ZERO, 0L).enabled());
        assertTrue(new LogRetention(Duration.ofMillis(1), 0L).enabled());
        assertTrue(new LogRetention(Duration.ZERO, 1L).enabled());
    }

    private static long endOffsetOf(List<SegmentInfo> segments) {
        SegmentInfo last = segments.get(segments.size() - 1);
        return last.baseOffset() + last.sizeBytes();
    }
}
