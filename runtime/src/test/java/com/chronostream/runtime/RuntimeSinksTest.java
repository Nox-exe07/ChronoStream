package com.chronostream.runtime;

import com.chronostream.dsl.ChronoProgram;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static com.chronostream.runtime.RuntimeTestSupport.compile;
import static com.chronostream.runtime.RuntimeTestSupport.event;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RuntimeSinksTest {

    @TempDir
    Path tempDir;

    @Test
    void directoryFactoryWritesLogAndFilePathTargets() throws IOException {
        ChronoProgram program = compile("""
                pipeline a {
                    source sensor_events
                    sink log
                }
                pipeline b {
                    source sensor_events
                    sink file("custom/out.ndjson")
                }
                """);
        try (RuntimeEngine engine = RuntimeEngine.create(
                program, RuntimeConfig.defaults(), RuntimeSinks.directory(tempDir))) {
            engine.accept(event("sensor-1", 1_000, "temperature", 1));
            engine.flush();
        }

        Path logFile = tempDir.resolve("a.ndjson");
        Path customFile = tempDir.resolve("custom").resolve("out.ndjson");
        assertTrue(Files.exists(logFile));
        assertTrue(Files.exists(customFile));

        String logLine = Files.readString(logFile, StandardCharsets.UTF_8);
        String customLine = Files.readString(customFile, StandardCharsets.UTF_8);
        assertTrue(logLine.startsWith("{\"pipeline\":\"a\""));
        assertTrue(customLine.startsWith("{\"pipeline\":\"b\""));
        assertTrue(logLine.endsWith("\n"));
        assertTrue(customLine.endsWith("\n"));
    }

    @Test
    void directoryFactoryRejectsDuplicateTargets() throws IOException {
        ChronoProgram program = compile("""
                pipeline a {
                    source sensor_events
                    sink file("same.ndjson")
                }
                pipeline b {
                    source sensor_events
                    sink file("same.ndjson")
                }
                """);
        IOException error = assertThrows(IOException.class, () -> RuntimeEngine.create(
                program, RuntimeConfig.defaults(), RuntimeSinks.directory(tempDir)));
        assertTrue(error.getMessage().contains("duplicate sink path"));
    }

    @Test
    void jsonlFileSinkTruncatesAndWritesLf() throws IOException {
        Path path = tempDir.resolve("result.ndjson");
        Files.writeString(path, "old content");
        OutputRecord record = new OutputRecord(
                "p", 0, 1, List.of(new OutputField("x", new RuntimeValue.Number(1))));
        try (JsonlFileSink sink = new JsonlFileSink(path)) {
            assertEquals(path.toAbsolutePath().normalize(), sink.path());
            sink.accept(record);
        }
        String content = Files.readString(path, StandardCharsets.UTF_8);
        assertFalse(content.contains("old content"));
        assertEquals(record.toJsonLine() + "\n", content);
        assertFalse(content.contains("\r\n"));
    }

    @Test
    void stdoutSinkFlushesButDoesNotCloseStream() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        PrintStream stream = new PrintStream(bytes, true, StandardCharsets.UTF_8);
        OutputRecord record = new OutputRecord(
                "p", 0, 1, List.of(new OutputField("x", new RuntimeValue.Number(1))));
        StdoutSink sink = new StdoutSink(stream);
        sink.accept(record);
        sink.close();
        stream.print("after");
        stream.flush();
        assertEquals(record.toJsonLine() + "\nafter", bytes.toString(StandardCharsets.UTF_8));
    }

    @Test
    void collectingSinkReturnsImmutableSnapshot() {
        CollectingSink sink = new CollectingSink();
        OutputRecord record = new OutputRecord(
                "p", 0, 1, List.of(new OutputField("x", new RuntimeValue.Number(1))));
        sink.accept(record);
        assertEquals(1, sink.size());
        List<OutputRecord> snapshot = sink.records();
        assertThrows(UnsupportedOperationException.class, () -> snapshot.add(record));
    }
}
