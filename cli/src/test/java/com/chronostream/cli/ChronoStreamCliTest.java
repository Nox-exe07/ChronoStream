package com.chronostream.cli;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.log.LogConfig;
import com.chronostream.log.SegmentedLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ChronoStreamCliTest {

    private static final String PROGRAM = """
            pipeline hot {
                source sensor_events
                filter temp >= 0
                group by device_id
                window tumbling 10s
                aggregate avg(temp) as avg_temp, count() as samples
                emit where samples >= 1
                sink log
            }
            """;

    @TempDir
    Path temp;

    @Test
    void compilesValidProgram() throws IOException {
        Path program = temp.resolve("program.chrono");
        Files.writeString(program, PROGRAM, StandardCharsets.UTF_8);

        Result result = run("compile", program.toString());

        assertEquals(0, result.exitCode());
        assertTrue(result.out().contains("Compiled 1 pipeline(s)"));
        assertTrue(result.out().contains("window: tumbling 10000ms"));
        assertTrue(result.out().contains("aggregate: avg as avg_temp, count as samples"));
    }

    @Test
    void reportsCompilationErrors() throws IOException {
        Path program = temp.resolve("broken.chrono");
        Files.writeString(program, "pipeline broken {", StandardCharsets.UTF_8);

        Result result = run("compile", program.toString());

        assertEquals(1, result.exitCode());
        assertTrue(result.out().contains("ERROR"));
        assertTrue(result.out().contains("SYNTAX"));
    }

    @Test
    void demoWritesProgramLogAndResults() throws IOException {
        Path output = temp.resolve("demo");

        Result result = run("demo", "--out", output.toString(), "--seed", "7");

        assertEquals(0, result.exitCode());
        assertTrue(Files.isRegularFile(output.resolve("demo.chrono")));
        assertTrue(Files.isDirectory(output.resolve("log")));
        Path results = output.resolve("results").resolve("high_temp_alerts.ndjson");
        assertTrue(Files.isRegularFile(results));
        assertTrue(Files.readAllLines(results, StandardCharsets.UTF_8).size() > 0);
        assertTrue(result.out().contains("Output SHA-256: "));
    }

    @Test
    void simulateAndReplayRoundTrip() throws IOException {
        Path program = temp.resolve("program.chrono");
        Files.writeString(program, PROGRAM, StandardCharsets.UTF_8);
        Path log = temp.resolve("log");
        Path output = temp.resolve("out");

        Result simulated = run("simulate", "--log", log.toString(), "--devices", "2",
                "--events", "40", "--interval-ms", "100", "--seed", "11", "--lateness-ms", "200");
        assertEquals(0, simulated.exitCode());
        assertTrue(simulated.out().contains("Records in log: "));

        Result replayed = run("replay", "--program", program.toString(), "--log", log.toString(),
                "--out", output.toString(), "--lateness-ms", "500");
        assertEquals(0, replayed.exitCode());
        assertTrue(replayed.out().contains("Replay complete"));
        assertTrue(Files.isRegularFile(output.resolve("hot.ndjson")));
    }

    @Test
    void prunesOldSegments() throws IOException {
        Path log = temp.resolve("prune-log");
        LogConfig config = new LogConfig(512, 64, 256, false);
        try (SegmentedLog segmentedLog = SegmentedLog.open(log, config)) {
            for (int i = 0; i < 40; i++) {
                segmentedLog.append(new SensorEvent(
                        "sensor-01", i * 1_000L, Map.of("temp", 20.0)));
            }
            assertTrue(segmentedLog.segments().size() > 1);
        }

        Result result = run("prune", "--log", log.toString(), "--retention-age-ms", "5000");

        assertEquals(0, result.exitCode());
        assertTrue(result.out().contains("Removed segments="));
        assertTrue(result.out().contains("Offsets: ["));
        assertTrue(result.out().contains("Records remaining: "));
    }

    @Test
    void pruneRequiresAtLeastOneLimit() {
        Result result = run("prune", "--log", temp.resolve("empty-log").toString());

        assertEquals(2, result.exitCode());
        assertTrue(result.err().contains("prune requires"));
    }

    @Test
    void rejectsUnknownCommandWithUsage() {
        Result result = run("unknown");

        assertEquals(2, result.exitCode());
        assertTrue(result.err().contains("unknown command"));
        assertTrue(result.err().contains("Usage:"));
    }

    @Test
    void helpAndVersionAreSuccessful() {
        Result help = run("help");
        Result version = run("version");

        assertEquals(0, help.exitCode());
        assertTrue(help.out().contains("chronostream demo"));
        assertEquals(0, version.exitCode());
        assertTrue(version.out().contains("ChronoStream " + ChronoStreamCli.VERSION));
    }

    private Result run(String... args) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream outStream = new PrintStream(out, true, StandardCharsets.UTF_8);
                PrintStream errStream = new PrintStream(err, true, StandardCharsets.UTF_8)) {
            exitCode = new ChronoStreamCli(outStream, errStream).run(args);
        }
        return new Result(exitCode,
                out.toString(StandardCharsets.UTF_8),
                err.toString(StandardCharsets.UTF_8));
    }

    private record Result(int exitCode, String out, String err) {
    }
}
