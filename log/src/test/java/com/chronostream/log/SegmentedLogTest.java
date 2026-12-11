package com.chronostream.log;

import com.chronostream.core.codec.SensorEventCodec;
import com.chronostream.core.event.SensorEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SegmentedLogTest {

    @TempDir
    Path directory;

    private static LogConfig smallConfig() {
        return new LogConfig(512, 64, 256, false);
    }

    private static SensorEvent event(long timestampMillis, double temp) {
        return new SensorEvent("dev-1", timestampMillis, Map.of("temp", temp));
    }

    private static List<Path> dataFiles(Path directory) throws IOException {
        try (Stream<Path> stream = Files.list(directory)) {
            return stream
                    .filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().matches("segment-\\d{20}\\.log"))
                    .sorted()
                    .toList();
        }
    }

    @Test
    void appendsAndReadsBackTypedEvents() throws IOException {
        try (SegmentedLog log = SegmentedLog.open(directory, smallConfig())) {
            long firstOffset = log.append(event(1_000L, 21.5));
            long secondOffset = log.append(event(2_000L, 22.5));

            assertEquals(0L, firstOffset);
            assertTrue(secondOffset > firstOffset);
            assertEquals(2L, log.recordCount());
            assertTrue(log.endOffset() > secondOffset);

            List<LogRecord> records = log.readAll();
            assertEquals(2, records.size());
            assertEquals(firstOffset, records.get(0).offset());
            assertEquals(1_000L, records.get(0).timestampMillis());
            assertEquals("dev-1", records.get(0).deviceId());
            assertEquals(21.5, records.get(0).toSensorEvent().requireMeasurement("temp"));
            assertEquals(22.5, records.get(1).toSensorEvent().requireMeasurement("temp"));
        }
    }

    @Test
    void readsFromAnOffsetAndAtEnd() throws IOException {
        try (SegmentedLog log = SegmentedLog.open(directory, smallConfig())) {
            log.append(event(10L, 1.0));
            long second = log.append(event(20L, 2.0));
            log.append(event(30L, 3.0));

            List<LogRecord> fromSecond = log.readFrom(second);
            assertEquals(2, fromSecond.size());
            assertEquals(second, fromSecond.get(0).offset());
            assertEquals(20L, fromSecond.get(0).timestampMillis());

            assertTrue(log.readFrom(log.endOffset()).isEmpty());
            assertThrows(IllegalArgumentException.class, () -> log.readFrom(-1L));
            assertThrows(IllegalArgumentException.class, () -> log.readFrom(log.endOffset() + 1L));
        }
    }

    @Test
    void readsTimeRangesExactlyEvenWhenEventsAreOutOfOrder() throws IOException {
        try (SegmentedLog log = SegmentedLog.open(directory, smallConfig())) {
            log.append(event(300L, 3.0));
            log.append(event(100L, 1.0));
            log.append(event(200L, 2.0));
            log.append(event(250L, 2.5));

            List<LogRecord> range = log.readRange(150L, 260L);
            assertEquals(2, range.size());
            assertEquals(List.of(200L, 250L), range.stream().map(LogRecord::timestampMillis).toList());

            List<LogRecord> inclusiveStart = log.readRange(100L, 200L);
            assertEquals(1, inclusiveStart.size());
            assertEquals(100L, inclusiveStart.get(0).timestampMillis());

            assertTrue(log.readRange(500L, 600L).isEmpty());
            assertTrue(log.readRange(100L, 100L).isEmpty());
            assertThrows(IllegalArgumentException.class, () -> log.readRange(-1L, 10L));
            assertThrows(IllegalArgumentException.class, () -> log.readRange(20L, 10L));
        }
    }

    @Test
    void rollsSegmentsAndReopensWithoutLosingData() throws IOException {
        List<Long> offsets = new ArrayList<>();
        int recordCount = 50;
        try (SegmentedLog log = SegmentedLog.open(directory, smallConfig())) {
            for (int i = 0; i < recordCount; i++) {
                offsets.add(log.append(event(i * 1_000L, i)));
            }
            assertEquals(recordCount, log.recordCount());
            List<SegmentInfo> segments = log.segments();
            assertTrue(segments.size() > 1, "expected multiple segments");
            long totalRecords = 0;
            for (int i = 0; i < segments.size(); i++) {
                SegmentInfo info = segments.get(i);
                assertTrue(info.sizeBytes() <= smallConfig().segmentSizeBytes());
                assertFalse(info.isEmpty());
                totalRecords += info.recordCount();
                if (i > 0) {
                    SegmentInfo previous = segments.get(i - 1);
                    assertEquals(previous.baseOffset() + previous.sizeBytes(), info.baseOffset());
                }
            }
            assertEquals(recordCount, totalRecords);
            assertEquals(recordCount, log.readAll().size());
            assertEquals(offsets, log.readAll().stream().map(LogRecord::offset).toList());
        }

        try (SegmentedLog reopened = SegmentedLog.open(directory, smallConfig())) {
            assertEquals(recordCount, reopened.recordCount());
            assertEquals(offsets, reopened.readAll().stream().map(LogRecord::offset).toList());
            long newOffset = reopened.append(event(99_000L, 99.0));
            assertTrue(newOffset >= offsets.get(offsets.size() - 1));
            assertEquals(recordCount + 1, reopened.recordCount());
            assertEquals(recordCount + 1, reopened.readAll().size());
        }
    }

    @Test
    void readsFromOffsetsAcrossSegments() throws IOException {
        List<Long> offsets = new ArrayList<>();
        try (SegmentedLog log = SegmentedLog.open(directory, smallConfig())) {
            for (int i = 0; i < 30; i++) {
                offsets.add(log.append(event(i * 1_000L, i)));
            }
            assertTrue(log.segments().size() > 1);

            long start = offsets.get(20);
            List<LogRecord> records = log.readFrom(start);
            assertEquals(10, records.size());
            assertEquals(offsets.subList(20, 30),
                    records.stream().map(LogRecord::offset).toList());
        }
    }

    @Test
    void buildsAndPersistsSparseIndex() throws IOException {
        LogConfig config = new LogConfig(4_096, 64, 512, false);
        try (SegmentedLog log = SegmentedLog.open(directory, config)) {
            for (int i = 0; i < 30; i++) {
                log.append(event(i * 1_000L, i));
            }
            List<SegmentInfo> segments = log.segments();
            assertEquals(1, segments.size());
            SegmentInfo info = segments.get(0);
            assertTrue(info.indexEntryCount() > 1, "sparse index should contain several entries");
            Path indexFile = directory.resolve(
                    String.format("segment-%020d.idx", info.baseOffset()));
            assertTrue(Files.exists(indexFile));
            assertEquals(info.indexEntryCount() * 16L, Files.size(indexFile));
        }

        try (SegmentedLog reopened = SegmentedLog.open(directory, config)) {
            SegmentInfo info = reopened.segments().get(0);
            Path indexFile = directory.resolve(
                    String.format("segment-%020d.idx", info.baseOffset()));
            assertEquals(info.indexEntryCount() * 16L, Files.size(indexFile));
            assertEquals(30, reopened.readAll().size());
        }
    }

    @Test
    void createsOneEmptySegmentForANewLog() throws IOException {
        try (SegmentedLog log = SegmentedLog.open(directory, smallConfig())) {
            assertEquals(0L, log.recordCount());
            assertEquals(0L, log.startOffset());
            assertEquals(0L, log.endOffset());
            assertTrue(log.readAll().isEmpty());
            assertEquals(1, log.segments().size());
            assertTrue(log.segments().get(0).isEmpty());
            assertEquals(-1L, log.segments().get(0).minTimestampMillis());
            assertEquals(-1L, log.segments().get(0).maxTimestampMillis());
        }
    }

    @Test
    void supportsConcurrentAppendsFromVirtualThreads() throws Exception {
        int threadCount = 8;
        int recordsPerThread = 50;
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Long>> futures = new ArrayList<>();
        try (SegmentedLog log = SegmentedLog.open(directory)) {
            for (int thread = 0; thread < threadCount; thread++) {
                int id = thread;
                futures.add(executor.submit(() -> {
                    start.await();
                    for (int i = 0; i < recordsPerThread; i++) {
                        log.append("dev-" + id, id * 1_000_000L + i, SensorEventCodec.encode(
                                new SensorEvent("dev-" + id, id * 1_000_000L + i, Map.of("temp", (double) i))));
                    }
                    return log.recordCount();
                }));
            }
            start.countDown();
            for (Future<Long> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }

            assertEquals(threadCount * recordsPerThread, log.recordCount());
            List<LogRecord> records = log.readAll();
            assertEquals(threadCount * recordsPerThread, records.size());
            Set<String> devices = new HashSet<>();
            for (LogRecord record : records) {
                devices.add(record.deviceId());
            }
            assertEquals(threadCount, devices.size());
        } finally {
            executor.shutdown();
            assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
        }
    }

    @Test
    void rejectsInvalidInputs() throws IOException {
        try (SegmentedLog log = SegmentedLog.open(directory, smallConfig())) {
            assertThrows(IllegalArgumentException.class,
                    () -> log.append(" ", 1L, new byte[0]));
            assertThrows(IllegalArgumentException.class,
                    () -> log.append("dev", -1L, new byte[0]));
            assertThrows(IllegalArgumentException.class,
                    () -> log.append("dev", 1L, new byte[300]));
            assertThrows(NullPointerException.class, () -> log.append(null));
        }
    }

    @Test
    void operationsFailAfterClose() throws IOException {
        SegmentedLog log = SegmentedLog.open(directory, smallConfig());
        log.close();
        log.close();
        assertThrows(IllegalStateException.class, log::readAll);
        assertThrows(IllegalStateException.class, () -> log.append(event(1L, 1.0)));
        assertThrows(IllegalStateException.class, log::segments);
    }

    @Test
    void appendRawPayloadAndDecode() throws IOException {
        byte[] payload = SensorEventCodec.encodeMeasurements(Map.of("vibration", 2.5));
        try (SegmentedLog log = SegmentedLog.open(directory, smallConfig())) {
            long offset = log.append("raw-device", 42L, payload);
            LogRecord record = log.readAll().get(0);
            assertEquals(offset, record.offset());
            assertEquals(2.5, record.toSensorEvent().requireMeasurement("vibration"));
        }
    }

    @Test
    void manySegmentsRemainReadable() throws IOException {
        try (SegmentedLog log = SegmentedLog.open(directory, smallConfig())) {
            IntStream.range(0, 200).forEach(i -> {
                try {
                    log.append(event(i, i));
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
            assertTrue(log.segments().size() >= 10);
            assertEquals(200, log.readAll().size());
            assertEquals(200, log.readRange(0L, 200_000L).size());
        }
    }
}
