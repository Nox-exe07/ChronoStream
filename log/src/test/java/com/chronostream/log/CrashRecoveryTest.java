package com.chronostream.log;

import com.chronostream.core.event.SensorEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CrashRecoveryTest {

    @TempDir
    Path directory;

    private static SensorEvent event(long timestampMillis, double temp) {
        return new SensorEvent("dev-recovery", timestampMillis, Map.of("temp", temp));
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

    private static void flipByte(Path file, long position) throws IOException {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            ByteBuffer one = ByteBuffer.allocate(1);
            int read = channel.read(one, position);
            assertEquals(1, read);
            byte original = one.get(0);
            channel.write(ByteBuffer.wrap(new byte[]{(byte) (original ^ 0xFF)}), position);
        }
    }

    private static String segmentFileName(long baseOffset, String suffix) {
        return String.format(Locale.ROOT, "segment-%020d%s", baseOffset, suffix);
    }

    @Test
    void truncatesTornTailOfNewestSegment() throws IOException {
        LogConfig config = new LogConfig(4_096, 64, 512, false);
        try (SegmentedLog log = SegmentedLog.open(directory, config)) {
            log.append(event(1_000L, 1.0));
            log.append(event(2_000L, 2.0));
            log.append(event(3_000L, 3.0));
        }

        Path file = dataFiles(directory).get(0);
        long size = Files.size(file);
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.truncate(size - 3);
        }

        try (SegmentedLog recovered = SegmentedLog.open(directory, config)) {
            assertEquals(2L, recovered.recordCount());
            assertEquals(List.of(1_000L, 2_000L),
                    recovered.readAll().stream().map(LogRecord::timestampMillis).toList());
            recovered.append(event(4_000L, 4.0));
            assertEquals(3L, recovered.recordCount());
            assertEquals(4_000L, recovered.readAll().get(2).timestampMillis());
        }
    }

    @Test
    void truncatesRecordWithBadCrcInNewestSegment() throws IOException {
        LogConfig config = new LogConfig(4_096, 64, 512, false);
        long corruptedOffset;
        try (SegmentedLog log = SegmentedLog.open(directory, config)) {
            log.append(event(1_000L, 1.0));
            log.append(event(2_000L, 2.0));
            corruptedOffset = log.append(event(3_000L, 3.0));
        }

        Path file = dataFiles(directory).get(0);
        flipByte(file, corruptedOffset + 6);

        try (SegmentedLog recovered = SegmentedLog.open(directory, config)) {
            assertEquals(2L, recovered.recordCount());
            assertEquals(2_000L, recovered.readAll().get(1).timestampMillis());
            recovered.append(event(5_000L, 5.0));
            assertEquals(3L, recovered.recordCount());
        }
    }

    @Test
    void refusesToOpenCorruptionInSealedSegment() throws IOException {
        LogConfig config = new LogConfig(512, 64, 256, false);
        try (SegmentedLog log = SegmentedLog.open(directory, config)) {
            for (int i = 0; i < 40; i++) {
                log.append(event(i * 1_000L, i));
            }
            assertTrue(log.segments().size() > 1);
        }

        Path firstSegment = dataFiles(directory).get(0);
        flipByte(firstSegment, 6);

        CorruptLogException failure = assertThrows(CorruptLogException.class,
                () -> SegmentedLog.open(directory, config));
        assertTrue(failure.getMessage().contains("sealed segment"), failure.getMessage());
    }

    @Test
    void truncatesIncompleteLengthHeaderAtTail() throws IOException {
        LogConfig config = new LogConfig(4_096, 64, 512, false);
        long sizeBefore;
        try (SegmentedLog log = SegmentedLog.open(directory, config)) {
            log.append(event(1_000L, 1.0));
            log.append(event(2_000L, 2.0));
            sizeBefore = Files.size(dataFiles(directory).get(0));
        }

        Path file = dataFiles(directory).get(0);
        Files.write(file, new byte[]{0x01, 0x02}, StandardOpenOption.APPEND);

        try (SegmentedLog recovered = SegmentedLog.open(directory, config)) {
            assertEquals(2L, recovered.recordCount());
            assertEquals(sizeBefore, Files.size(file));
            recovered.append(event(3_000L, 3.0));
            assertEquals(3L, recovered.recordCount());
        }
    }

    @Test
    void truncatesImpossibleRecordLengthAtTail() throws IOException {
        LogConfig config = new LogConfig(4_096, 64, 512, false);
        long sizeBefore;
        try (SegmentedLog log = SegmentedLog.open(directory, config)) {
            log.append(event(1_000L, 1.0));
            sizeBefore = Files.size(dataFiles(directory).get(0));
        }

        Path file = dataFiles(directory).get(0);
        ByteBuffer garbage = ByteBuffer.allocate(8);
        garbage.putInt(1_000_000);
        garbage.putInt(1234);
        Files.write(file, garbage.array(), StandardOpenOption.APPEND);

        try (SegmentedLog recovered = SegmentedLog.open(directory, config)) {
            assertEquals(1L, recovered.recordCount());
            assertEquals(sizeBefore, Files.size(file));
        }
    }

    @Test
    void truncatesZeroFilledTail() throws IOException {
        LogConfig config = new LogConfig(4_096, 64, 512, false);
        long sizeBefore;
        try (SegmentedLog log = SegmentedLog.open(directory, config)) {
            log.append(event(1_000L, 1.0));
            sizeBefore = Files.size(dataFiles(directory).get(0));
        }

        Path file = dataFiles(directory).get(0);
        Files.write(file, new byte[64], StandardOpenOption.APPEND);

        try (SegmentedLog recovered = SegmentedLog.open(directory, config)) {
            assertEquals(1L, recovered.recordCount());
            assertEquals(sizeBefore, Files.size(file));
        }
    }

    @Test
    void deletesEmptyTrailingSegmentLeftByCrash() throws IOException {
        LogConfig config = new LogConfig(4_096, 64, 512, false);
        long endOffset;
        try (SegmentedLog log = SegmentedLog.open(directory, config)) {
            log.append(event(1_000L, 1.0));
            log.append(event(2_000L, 2.0));
            endOffset = log.endOffset();
        }

        Path emptyData = directory.resolve(segmentFileName(endOffset, ".log"));
        Path emptyIndex = directory.resolve(segmentFileName(endOffset, ".idx"));
        Files.createFile(emptyData);
        Files.createFile(emptyIndex);

        try (SegmentedLog recovered = SegmentedLog.open(directory, config)) {
            assertEquals(1, recovered.segments().size());
            assertEquals(2L, recovered.recordCount());
            recovered.append(event(3_000L, 3.0));
            assertEquals(3L, recovered.recordCount());
            assertEquals(3L, recovered.readAll().size());
        }
        assertFalse(Files.exists(emptyData));
    }

    @Test
    void recoversLastSegmentAfterEarlierSegmentsRemainIntact() throws IOException {
        LogConfig config = new LogConfig(512, 64, 256, false);
        try (SegmentedLog log = SegmentedLog.open(directory, config)) {
            for (int i = 0; i < 40; i++) {
                log.append(event(i * 1_000L, i));
            }
        }

        List<Path> files = dataFiles(directory);
        assertTrue(files.size() > 1);
        Path lastSegment = files.get(files.size() - 1);
        long size = Files.size(lastSegment);
        try (FileChannel channel = FileChannel.open(lastSegment, StandardOpenOption.WRITE)) {
            channel.truncate(size - 5);
        }

        try (SegmentedLog recovered = SegmentedLog.open(directory, config)) {
            assertTrue(recovered.recordCount() < 40);
            assertTrue(recovered.recordCount() >= 36);
            assertEquals(recovered.recordCount(), recovered.readAll().size());
            recovered.append(event(100_000L, 100.0));
            assertEquals(recovered.recordCount(), recovered.readAll().size());
        }
    }

    @Test
    void recoversUnicodeDeviceIds() throws IOException {
        LogConfig config = new LogConfig(4_096, 64, 512, false);
        String deviceId = "d\u00e9vice-\u03a9";
        byte[] payload = "payload".getBytes(StandardCharsets.UTF_8);
        try (SegmentedLog log = SegmentedLog.open(directory, config)) {
            log.append(deviceId, 1_234L, payload);
        }
        try (SegmentedLog recovered = SegmentedLog.open(directory, config)) {
            assertEquals(deviceId, recovered.readAll().get(0).deviceId());
        }
    }
}
