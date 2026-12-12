package com.chronostream.cli;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.core.time.ManualClock;
import com.chronostream.dsl.Aggregation;
import com.chronostream.dsl.ChronoProgram;
import com.chronostream.dsl.Diagnostic;
import com.chronostream.dsl.DslAnalysis;
import com.chronostream.dsl.DslCompiler;
import com.chronostream.dsl.Pipeline;
import com.chronostream.dsl.SinkSpec;
import com.chronostream.dsl.WindowSpec;
import com.chronostream.ingest.EventSink;
import com.chronostream.ingest.IngestConfig;
import com.chronostream.ingest.IngestServer;
import com.chronostream.ingest.IngestStats;
import com.chronostream.log.LogRetention;
import com.chronostream.log.PruneResult;
import com.chronostream.log.SegmentedLog;
import com.chronostream.runtime.PipelineStats;
import com.chronostream.runtime.ReplayRunner;
import com.chronostream.runtime.RuntimeConfig;
import com.chronostream.runtime.RuntimeReport;
import com.chronostream.runtime.RuntimeSinks;
import com.chronostream.simulator.DeviceProfile;
import com.chronostream.simulator.DeviceSimulator;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class ChronoStreamCli {

    public static final String VERSION = "0.1.0";

    private static final long DEMO_START_MILLIS = 1_700_000_000_000L;
    private static final long DEFAULT_FAULT_LATENESS_MILLIS = 750L;
    private static final int DEFAULT_DEVICES = 3;
    private static final int DEFAULT_EVENTS_PER_DEVICE = 80;
    private static final long DEFAULT_INTERVAL_MILLIS = 250L;

    private static final String DEMO_PROGRAM = """
            pipeline high_temp_alerts {
                source sensor_events
                description "Average and peak temperature per device in 10-second tumbling windows."
                filter temp >= 0
                group by device_id
                window tumbling 10s
                aggregate avg(temp) as avg_temp,
                          max(temp) as peak_temp,
                          count() as samples
                emit where samples >= 3
                sink log
            }
            """;

    private final PrintStream out;
    private final PrintStream err;
    private final DslCompiler compiler;

    public ChronoStreamCli(PrintStream out, PrintStream err) {
        this.out = Objects.requireNonNull(out, "out must not be null");
        this.err = Objects.requireNonNull(err, "err must not be null");
        this.compiler = new DslCompiler();
    }

    public static void main(String[] args) {
        int exitCode = new ChronoStreamCli(System.out, System.err).run(args);
        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }

    public int run(String... args) {
        String[] safeArgs = args == null ? new String[0] : args;
        try {
            return dispatch(safeArgs);
        } catch (CliUsageException e) {
            err.println("error: " + e.getMessage());
            err.println();
            printUsage(err);
            return 2;
        } catch (CliExecutionException | IOException e) {
            err.println("error: " + e.getMessage());
            return 1;
        } catch (RuntimeException e) {
            err.println("error: " + e.getMessage());
            return 1;
        }
    }

    private int dispatch(String[] args) throws IOException {
        if (args.length == 0) {
            printUsage(out);
            return 0;
        }
        String command = args[0];
        if (command.equals("help") || command.equals("--help") || command.equals("-h")) {
            printUsage(out);
            return 0;
        }
        if (command.equals("version") || command.equals("--version")) {
            out.println("ChronoStream " + VERSION);
            return 0;
        }
        return switch (command) {
            case "compile" -> compileCommand(args);
            case "simulate" -> simulateCommand(args);
            case "replay" -> replayCommand(args);
            case "demo" -> demoCommand(args);
            case "prune" -> pruneCommand(args);
            case "serve" -> serveCommand(args);
            default -> throw usage("unknown command '" + command + "'");
        };
    }

    private int compileCommand(String[] args) throws IOException {
        if (args.length != 2) {
            throw usage("compile expects exactly one program file");
        }
        Path programPath = Path.of(args[1]);
        if (!Files.isRegularFile(programPath)) {
            throw new CliExecutionException("program file not found: " + programPath);
        }
        String source = Files.readString(programPath, StandardCharsets.UTF_8);
        DslAnalysis analysis = compiler.analyze(source);
        printDiagnostics(analysis);
        if (analysis.hasErrors()) {
            return 1;
        }
        ChronoProgram program = analysis.program().orElseThrow();
        out.printf("Compiled %d pipeline(s) from %s%n", program.pipelines().size(),
                programPath.toAbsolutePath().normalize());
        for (Pipeline pipeline : program.pipelines()) {
            printPipeline(pipeline);
        }
        return 0;
    }

    private int simulateCommand(String[] args) throws IOException {
        Map<String, String> options = parseOptions(args, 1, Set.of(
                "--log", "--devices", "--events", "--interval-ms", "--seed", "--lateness-ms"));
        Path logDirectory = requiredPath(options, "--log");
        int devices = intOption(options, "--devices", DEFAULT_DEVICES, 1, 1_000);
        int events = intOption(options, "--events", DEFAULT_EVENTS_PER_DEVICE, 1, 1_000_000);
        long interval = longOption(options, "--interval-ms", DEFAULT_INTERVAL_MILLIS, 1, 3_600_000);
        long seed = longOption(options, "--seed", 42L, Long.MIN_VALUE, Long.MAX_VALUE);
        long lateness = longOption(options, "--lateness-ms", DEFAULT_FAULT_LATENESS_MILLIS, 0, 86_400_000);

        Generation generation = generate(logDirectory, devices, events, interval, seed, lateness);
        out.printf("Simulated %d new events across %d device(s)%n", generation.appended(), devices);
        out.printf("Log: %s%n", generation.logDirectory());
        out.printf("Event time range: %d..%d%n", generation.minTimestamp(), generation.maxTimestamp());
        out.printf("Records in log: %d%n", generation.recordCount());
        return 0;
    }

    private int replayCommand(String[] args) throws IOException {
        Map<String, String> options = parseOptions(args, 1, Set.of(
                "--program", "--log", "--from", "--to", "--out", "--lateness-ms"));
        Path programPath = requiredPath(options, "--program");
        Path logDirectory = requiredPath(options, "--log");
        Path outputDirectory = pathOption(options, "--out", Path.of("out"));
        long from = longOption(options, "--from", 0L, 0L, Long.MAX_VALUE);
        long to = longOption(options, "--to", Long.MAX_VALUE, 0L, Long.MAX_VALUE);
        long lateness = longOption(options, "--lateness-ms", 0L, 0L, 86_400_000);
        if (to < from) {
            throw usage("--to must be greater than or equal to --from");
        }

        ChronoProgram program = loadProgram(programPath);
        RuntimeConfig config = new RuntimeConfig(lateness, 10_000, 100_000);
        RuntimeReport report;
        try (SegmentedLog log = SegmentedLog.open(logDirectory)) {
            report = ReplayRunner.replay(log, from, to, program, config,
                    RuntimeSinks.directory(outputDirectory));
        }
        out.println("Replay complete");
        out.printf("Range: [%d, %d)%n", from, to);
        printReport(report, outputDirectory);
        return 0;
    }

    private int demoCommand(String[] args) throws IOException {
        Map<String, String> options = parseOptions(args, 1, Set.of("--out", "--seed"));
        Path outputDirectory = pathOption(options, "--out", Path.of("demo-out"))
                .toAbsolutePath().normalize();
        long seed = longOption(options, "--seed", 42L, Long.MIN_VALUE, Long.MAX_VALUE);
        Path logDirectory = outputDirectory.resolve("log");
        Path resultsDirectory = outputDirectory.resolve("results");
        deleteTree(logDirectory);
        deleteTree(resultsDirectory);
        Files.createDirectories(outputDirectory);

        Path programPath = outputDirectory.resolve("demo.chrono");
        Files.writeString(programPath, DEMO_PROGRAM, StandardCharsets.UTF_8);

        Generation generation = generate(
                logDirectory, DEFAULT_DEVICES, DEFAULT_EVENTS_PER_DEVICE,
                DEFAULT_INTERVAL_MILLIS, seed, DEFAULT_FAULT_LATENESS_MILLIS);
        ChronoProgram program = compileSource(DEMO_PROGRAM);
        RuntimeConfig config = new RuntimeConfig(DEFAULT_FAULT_LATENESS_MILLIS, 10_000, 100_000);
        RuntimeReport report;
        try (SegmentedLog log = SegmentedLog.open(logDirectory)) {
            report = ReplayRunner.replay(log, 0L, Long.MAX_VALUE, program, config,
                    RuntimeSinks.directory(resultsDirectory));
        }

        out.println("ChronoStream demo complete");
        out.printf("Program: %s%n", programPath);
        out.printf("Input events: %d across %d devices%n", generation.appended(), DEFAULT_DEVICES);
        out.printf("Input log: %s%n", logDirectory);
        printReport(report, resultsDirectory);
        return 0;
    }

    private int pruneCommand(String[] args) throws IOException {
        Map<String, String> options = parseOptions(args, 1, Set.of(
                "--log", "--retention-age-ms", "--retention-max-bytes"));
        Path logDirectory = requiredPath(options, "--log");
        long ageMillis = longOption(options, "--retention-age-ms", 0L, 0L, Long.MAX_VALUE);
        long maxBytes = longOption(options, "--retention-max-bytes", 0L, 0L, Long.MAX_VALUE);
        if (ageMillis == 0L && maxBytes == 0L) {
            throw usage("prune requires --retention-age-ms or --retention-max-bytes");
        }

        LogRetention retention = new LogRetention(Duration.ofMillis(ageMillis), maxBytes);
        try (SegmentedLog log = SegmentedLog.open(logDirectory)) {
            PruneResult result = log.prune(retention);
            out.printf("Removed segments=%d records=%d bytes=%d%n",
                    result.removedSegments(), result.removedRecords(), result.removedBytes());
            out.printf("Offsets: [%d, %d)%n", result.startOffset(), result.endOffset());
            out.printf("Records remaining: %d%n", log.recordCount());
        }
        return 0;
    }

    private int serveCommand(String[] args) throws IOException {
        Map<String, String> options = parseOptions(args, 1, Set.of(
                "--log", "--bind", "--tcp-port", "--udp-port", "--max-frame", "--queue",
                "--retention-age-ms", "--retention-max-bytes", "--retention-interval-ms",
                "--ops-port", "--ops-bind", "--program", "--out", "--http-port", "--http-bind",
                "--lateness-ms", "--simulate", "--simulate-devices", "--simulate-interval-ms"),
                Set.of("--simulate"));
        Path logDirectory = requiredPath(options, "--log");
        long retentionAgeMillis = longOption(options, "--retention-age-ms", 0L, 0L, Long.MAX_VALUE);
        long retentionMaxBytes = longOption(options, "--retention-max-bytes", 0L, 0L, Long.MAX_VALUE);
        long retentionIntervalMillis = longOption(
                options, "--retention-interval-ms", 60_000L, 1_000L, 86_400_000L);
        LogRetention retention = new LogRetention(
                Duration.ofMillis(retentionAgeMillis), retentionMaxBytes);
        IngestConfig defaults = IngestConfig.defaults();
        IngestConfig config = new IngestConfig(
                options.getOrDefault("--bind", defaults.bindHost()),
                intOption(options, "--tcp-port", defaults.tcpPort(), 0, 65_535),
                intOption(options, "--udp-port", defaults.udpPort(), 0, 65_535),
                intOption(options, "--max-frame", defaults.maxFrameBytes(),
                        IngestConfig.MIN_FRAME_BYTES, IngestConfig.HARD_MAX_FRAME_BYTES),
                intOption(options, "--queue", defaults.queueCapacity(), 1, 10_000_000),
                defaults.shutdownTimeout());

        if (options.containsKey("--program")) {
            return serveLive(logDirectory, options, config, retention, retentionIntervalMillis);
        }
        if (options.containsKey("--out") || options.containsKey("--http-port")
                || options.containsKey("--http-bind") || options.containsKey("--lateness-ms")
                || options.containsKey("--simulate") || options.containsKey("--simulate-devices")
                || options.containsKey("--simulate-interval-ms")) {
            throw usage("live options require --program");
        }

        try (SegmentedLog log = SegmentedLog.open(logDirectory);
                IngestServer server = new IngestServer(log, config);
                OpsHttpServer ops = options.containsKey("--ops-port")
                        ? new OpsHttpServer(
                                options.getOrDefault("--ops-bind", "127.0.0.1"),
                                intOption(options, "--ops-port", 0, 0, 65_535),
                                server::stats)
                        : null) {
            if (retention.enabled()) {
                PruneResult startupPrune = log.prune(retention);
                if (startupPrune.changed()) {
                    out.printf("Retention removed %d segment(s) at startup%n",
                            startupPrune.removedSegments());
                }
            }

            if (ops != null) {
                ops.start();
            }

            CountDownLatch stopped = new CountDownLatch(1);
            Thread hook = new Thread(() -> {
                server.close();
                stopped.countDown();
            }, "chronostream-shutdown");
            Runtime.getRuntime().addShutdownHook(hook);

            out.printf("Ingest listening on tcp://%s:%d and udp://%s:%d%n",
                    config.bindHost(), server.tcpPort(), config.bindHost(), server.udpPort());
            if (retention.enabled()) {
                out.printf("Retention: age=%dms maxBytes=%d interval=%dms%n",
                        retention.maxAgeMillis(), retention.maxBytes(), retentionIntervalMillis);
            }
            if (ops != null) {
                out.printf("Ops: %s/healthz  %s/metrics  %s/stats%n",
                        ops.url(), ops.url(), ops.url());
            }
            out.println("Press Ctrl+C to stop.");
            long retentionIntervalNanos = TimeUnit.MILLISECONDS.toNanos(retentionIntervalMillis);
            long nextPruneNanos = System.nanoTime() + retentionIntervalNanos;
            try {
                while (stopped.getCount() > 0 && server.stats().running()) {
                    stopped.await(1, TimeUnit.SECONDS);
                    if (retention.enabled() && System.nanoTime() >= nextPruneNanos) {
                        PruneResult result = log.prune(retention);
                        if (result.changed()) {
                            out.printf("Retention removed segments=%d records=%d bytes=%d%n",
                                    result.removedSegments(), result.removedRecords(),
                                    result.removedBytes());
                        }
                        nextPruneNanos = System.nanoTime() + retentionIntervalNanos;
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                server.close();
                try {
                    Runtime.getRuntime().removeShutdownHook(hook);
                } catch (IllegalStateException ignored) {
                    // The JVM is already shutting down.
                }
            }

            IngestStats stats = server.stats();
            out.printf("Frames=%d decoded=%d appended=%d dropped=%d invalid=%d ioErrors=%d%n",
                    stats.framesReceived(), stats.eventsDecoded(), stats.eventsAppended(),
                    stats.eventsDropped(), stats.invalidFrames(), stats.ioErrors());
            if (stats.failureMessage() != null) {
                err.println("ingest failure: " + stats.failureMessage());
                return 1;
            }
            return 0;
        }
    }

    private int serveLive(
            Path logDirectory,
            Map<String, String> options,
            IngestConfig config,
            LogRetention retention,
            long retentionIntervalMillis) throws IOException {
        Path programPath = requiredPath(options, "--program");
        ChronoProgram program = loadProgram(programPath);
        Path outputDirectory = pathOption(options, "--out", null);
        int httpPort = intOption(options, "--http-port", 8080, 0, 65_535);
        String httpBind = options.getOrDefault("--http-bind", "127.0.0.1");
        long lateness = longOption(
                options, "--lateness-ms", DEFAULT_FAULT_LATENESS_MILLIS, 0, 86_400_000);
        boolean simulate = options.containsKey("--simulate");
        int simulateDevices = intOption(
                options, "--simulate-devices", DEFAULT_DEVICES, 1, 1_000);
        long simulateInterval = longOption(
                options, "--simulate-interval-ms", DEFAULT_INTERVAL_MILLIS, 10, 3_600_000);
        RuntimeConfig runtimeConfig = new RuntimeConfig(lateness, 10_000, 100_000);

        LiveHub hub = new LiveHub();
        AtomicBoolean feedRunning = new AtomicBoolean(true);
        AtomicReference<IOException> feedFailure = new AtomicReference<>();
        try (SegmentedLog log = SegmentedLog.open(logDirectory)) {
            if (retention.enabled()) {
                PruneResult startupPrune = log.prune(retention);
                if (startupPrune.changed()) {
                    out.printf("Retention removed %d segment(s) at startup%n",
                            startupPrune.removedSegments());
                }
            }

            try (LiveSession session = new LiveSession(
                         log, program, runtimeConfig, outputDirectory, hub);
                    IngestServer server = new IngestServer(session.sink(), config)) {
                LiveHttpServer http = null;
                OpsHttpServer ops = null;
                Thread feed = null;
                Thread hook = null;
                try {
                    http = new LiveHttpServer(httpBind, httpPort, hub);
                    ops = options.containsKey("--ops-port")
                            ? new OpsHttpServer(
                                    options.getOrDefault("--ops-bind", "127.0.0.1"),
                                    intOption(options, "--ops-port", 0, 0, 65_535),
                                    server::stats)
                            : null;
                    http.start();
                    if (ops != null) {
                        ops.start();
                    }

                    CountDownLatch stopped = new CountDownLatch(1);
                    hook = new Thread(() -> {
                        server.close();
                        stopped.countDown();
                    }, "chronostream-live-shutdown");
                    Runtime.getRuntime().addShutdownHook(hook);

                    out.printf("Ingest listening on tcp://%s:%d and udp://%s:%d%n",
                            config.bindHost(), server.tcpPort(), config.bindHost(), server.udpPort());
                    out.printf("Live engine: %s/  SSE: %s/api/events%n", http.url(), http.url());
                    out.printf("Program: %s%n", programPath.toAbsolutePath().normalize());
                    out.printf("Output: %s%n",
                            outputDirectory == null ? "SSE only" : outputDirectory.toAbsolutePath());
                    if (retention.enabled()) {
                        out.printf("Retention: age=%dms maxBytes=%d interval=%dms%n",
                                retention.maxAgeMillis(), retention.maxBytes(),
                                retentionIntervalMillis);
                    }
                    if (ops != null) {
                        out.printf("Ops: %s/healthz  %s/metrics  %s/stats%n",
                                ops.url(), ops.url(), ops.url());
                    }
                    if (simulate) {
                        feed = startLiveFeed(session.sink(), feedRunning, feedFailure,
                                server, simulateDevices, simulateInterval);
                        out.printf("Synthetic feed: %d device(s) every %dms%n",
                                simulateDevices, simulateInterval);
                    }
                    out.println("Press Ctrl+C to stop.");

                    long retentionIntervalNanos =
                            TimeUnit.MILLISECONDS.toNanos(retentionIntervalMillis);
                    long nextPruneNanos = System.nanoTime() + retentionIntervalNanos;
                    try {
                        while (stopped.getCount() > 0 && server.stats().running()) {
                            stopped.await(1, TimeUnit.SECONDS);
                            if (retention.enabled() && System.nanoTime() >= nextPruneNanos) {
                                PruneResult result = log.prune(retention);
                                if (result.changed()) {
                                    out.printf(
                                            "Retention removed segments=%d records=%d bytes=%d%n",
                                            result.removedSegments(), result.removedRecords(),
                                            result.removedBytes());
                                }
                                nextPruneNanos = System.nanoTime() + retentionIntervalNanos;
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                } finally {
                    feedRunning.set(false);
                    if (feed != null) {
                        feed.interrupt();
                        try {
                            feed.join(2_000);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    server.close();
                    if (http != null) {
                        http.close();
                    }
                    if (ops != null) {
                        ops.close();
                    }
                    if (hook != null) {
                        try {
                            Runtime.getRuntime().removeShutdownHook(hook);
                        } catch (IllegalStateException ignored) {
                            // The JVM is already shutting down.
                        }
                    }
                }

                IOException liveFailure = feedFailure.get();
                if (liveFailure != null) {
                    err.println("live feed failure: " + liveFailure.getMessage());
                    return 1;
                }
                IngestStats stats = server.stats();
                out.printf("Frames=%d decoded=%d appended=%d dropped=%d invalid=%d ioErrors=%d%n",
                        stats.framesReceived(), stats.eventsDecoded(), stats.eventsAppended(),
                        stats.eventsDropped(), stats.invalidFrames(), stats.ioErrors());
                out.printf("Live results emitted: %d%n", hub.resultsEmitted());
                if (stats.failureMessage() != null) {
                    err.println("ingest failure: " + stats.failureMessage());
                    return 1;
                }
                return 0;
            }
        }
    }

    private Thread startLiveFeed(
            EventSink sink,
            AtomicBoolean running,
            AtomicReference<IOException> failure,
            IngestServer server,
            int devices,
            long intervalMillis) {
        List<ManualClock> clocks = new ArrayList<>(devices);
        List<DeviceSimulator> simulators = new ArrayList<>(devices);
        for (int i = 0; i < devices; i++) {
            ManualClock clock = new ManualClock(DEMO_START_MILLIS + i * 100L);
            clocks.add(clock);
            DeviceProfile profile = DeviceProfile.of(String.format(Locale.ROOT, "sensor-%02d", i + 1))
                    .withBaselines(20.0 + i * 1.25, 1.0 + i * 0.05)
                    .withNoise(0.6, 0.02 + i * 0.004, 0.12)
                    .withFaults(0.02, 0.01, 0.05, DEFAULT_FAULT_LATENESS_MILLIS);
            simulators.add(new DeviceSimulator(profile, clock, 42L + i * 31L));
        }
        Thread thread = Thread.ofVirtual().name("chronostream-live-feed").unstarted(() -> {
            while (running.get()) {
                try {
                    for (DeviceSimulator simulator : simulators) {
                        for (SensorEvent event : simulator.nextEvents()) {
                            sink.append(event);
                        }
                    }
                    for (ManualClock clock : clocks) {
                        clock.advanceMillis(intervalMillis);
                    }
                    Thread.sleep(intervalMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (IOException e) {
                    failure.compareAndSet(null, e);
                    server.close();
                    return;
                }
            }
        });
        thread.start();
        return thread;
    }

    private Generation generate(
            Path logDirectory,
            int devices,
            int eventsPerDevice,
            long intervalMillis,
            long seed,
            long maxOutOfOrderMillis) throws IOException {
        List<ManualClock> clocks = new ArrayList<>(devices);
        List<DeviceSimulator> simulators = new ArrayList<>(devices);
        for (int i = 0; i < devices; i++) {
            ManualClock clock = new ManualClock(DEMO_START_MILLIS + i * 100L);
            clocks.add(clock);
            DeviceProfile profile = DeviceProfile.of(String.format(Locale.ROOT, "sensor-%02d", i + 1))
                    .withBaselines(20.0 + i * 1.25, 1.0 + i * 0.05)
                    .withNoise(0.6, 0.02 + i * 0.004, 0.12)
                    .withFaults(0.02, 0.01, 0.05, maxOutOfOrderMillis);
            simulators.add(new DeviceSimulator(profile, clock, seed + i * 31L));
        }

        long appended = 0L;
        long minTimestamp = Long.MAX_VALUE;
        long maxTimestamp = Long.MIN_VALUE;
        long recordCount;
        try (SegmentedLog log = SegmentedLog.open(logDirectory)) {
            for (int step = 0; step < eventsPerDevice; step++) {
                for (DeviceSimulator simulator : simulators) {
                    for (SensorEvent event : simulator.nextEvents()) {
                        log.append(event);
                        appended++;
                        minTimestamp = Math.min(minTimestamp, event.timestampMillis());
                        maxTimestamp = Math.max(maxTimestamp, event.timestampMillis());
                    }
                }
                for (ManualClock clock : clocks) {
                    clock.advanceMillis(intervalMillis);
                }
            }
            recordCount = log.recordCount();
        }
        return new Generation(
                logDirectory.toAbsolutePath().normalize(),
                appended,
                minTimestamp == Long.MAX_VALUE ? 0L : minTimestamp,
                maxTimestamp == Long.MIN_VALUE ? 0L : maxTimestamp,
                recordCount);
    }

    private ChronoProgram loadProgram(Path path) throws IOException {
        if (!Files.isRegularFile(path)) {
            throw new CliExecutionException("program file not found: " + path);
        }
        return compileSource(Files.readString(path, StandardCharsets.UTF_8), path);
    }

    private ChronoProgram compileSource(String source) {
        return compileSource(source, null);
    }

    private ChronoProgram compileSource(String source, Path path) {
        DslAnalysis analysis = compiler.analyze(source);
        printDiagnostics(analysis);
        if (analysis.hasErrors()) {
            String location = path == null ? "generated program" : path.toString();
            throw new CliExecutionException("DSL program contains errors: " + location);
        }
        return analysis.program().orElseThrow();
    }

    private void printDiagnostics(DslAnalysis analysis) {
        for (Diagnostic diagnostic : analysis.diagnostics()) {
            out.println(diagnostic.format());
        }
    }

    private void printReport(RuntimeReport report, Path outputDirectory) {
        out.printf("Events: %d%n", report.stats().eventsReceived());
        out.printf("Records: %d%n", report.stats().recordsEmitted());
        for (PipelineStats pipeline : report.stats().pipelines()) {
            out.printf("  %s: received=%d filtered=%d late=%d windows=%d records=%d%n",
                    pipeline.pipeline(), pipeline.eventsReceived(), pipeline.eventsFiltered(),
                    pipeline.eventsLate(), pipeline.windowsClosed(), pipeline.recordsEmitted());
        }
        out.printf("Output SHA-256: %s%n", report.outputSha256());
        out.printf("Output directory: %s%n", outputDirectory.toAbsolutePath().normalize());
    }

    private void printPipeline(Pipeline pipeline) {
        out.printf("  %s%n", pipeline.name());
        out.printf("    source: %s%n", pipeline.source().name());
        out.printf("    window: %s%n", pipeline.window()
                .map(ChronoStreamCli::windowText)
                .orElse("none (raw events)"));
        out.printf("    group by: %s%n", pipeline.groupBy().isEmpty()
                ? "none"
                : pipeline.groupBy().stream()
                        .map(field -> field.name())
                        .collect(Collectors.joining(", ")));
        if (pipeline.isAggregated()) {
            out.printf("    aggregate: %s%n", pipeline.aggregations().stream()
                    .map(ChronoStreamCli::aggregationText)
                    .collect(Collectors.joining(", ")));
        } else {
            out.println("    output: original event fields");
        }
        out.printf("    sink: %s%n", sinkText(pipeline.sink()));
    }

    private static String windowText(WindowSpec window) {
        return switch (window) {
            case WindowSpec.Tumbling tumbling -> "tumbling " + tumbling.sizeMillis() + "ms";
            case WindowSpec.Sliding sliding -> "sliding " + sliding.sizeMillis()
                    + "ms every " + sliding.slideMillis() + "ms";
        };
    }

    private static String aggregationText(Aggregation aggregation) {
        return aggregation.function().keyword() + " as " + aggregation.alias();
    }

    private static String sinkText(SinkSpec sink) {
        return switch (sink) {
            case SinkSpec.Log ignored -> "log";
            case SinkSpec.Stdout ignored -> "stdout";
            case SinkSpec.File file -> "file(" + file.path() + ")";
        };
    }

    private static Map<String, String> parseOptions(String[] args, int start, Set<String> allowed) {
        return parseOptions(args, start, allowed, Set.of());
    }

    private static Map<String, String> parseOptions(
            String[] args, int start, Set<String> allowed, Set<String> flags) {
        Map<String, String> options = new LinkedHashMap<>();
        for (int i = start; i < args.length; i++) {
            String token = args[i];
            if (!token.startsWith("--")) {
                throw usage("unexpected argument '" + token + "'");
            }
            int equals = token.indexOf('=');
            String key = equals >= 0 ? token.substring(0, equals) : token;
            if (!allowed.contains(key)) {
                throw usage("unknown option " + key);
            }
            String value;
            if (flags.contains(key)) {
                if (equals >= 0) {
                    throw usage(key + " does not take a value");
                }
                value = "true";
            } else if (equals >= 0) {
                value = token.substring(equals + 1);
            } else {
                if (i + 1 >= args.length) {
                    throw usage("missing value for " + key);
                }
                value = args[++i];
            }
            if (value.isEmpty()) {
                throw usage("empty value for " + key);
            }
            if (options.putIfAbsent(key, value) != null) {
                throw usage("duplicate option " + key);
            }
        }
        return options;
    }

    private static Path requiredPath(Map<String, String> options, String key) {
        String value = options.get(key);
        if (value == null) {
            throw usage("missing required option " + key);
        }
        return Path.of(value);
    }

    private static Path pathOption(Map<String, String> options, String key, Path defaultValue) {
        String value = options.get(key);
        return value == null ? defaultValue : Path.of(value);
    }

    private static int intOption(
            Map<String, String> options, String key, int defaultValue, int min, int max) {
        String value = options.get(key);
        if (value == null) {
            return defaultValue;
        }
        int parsed;
        try {
            parsed = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw usage(key + " must be an integer");
        }
        if (parsed < min || parsed > max) {
            throw usage(key + " must be in [" + min + ", " + max + "]");
        }
        return parsed;
    }

    private static long longOption(
            Map<String, String> options, String key, long defaultValue, long min, long max) {
        String value = options.get(key);
        if (value == null) {
            return defaultValue;
        }
        long parsed;
        try {
            parsed = Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw usage(key + " must be an integer");
        }
        if (parsed < min || parsed > max) {
            throw usage(key + " must be in [" + min + ", " + max + "]");
        }
        return parsed;
    }

    private static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (Stream<Path> stream = Files.walk(root)) {
            for (Path path : stream.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private static CliUsageException usage(String message) {
        return new CliUsageException(message);
    }

    private static void printUsage(PrintStream stream) {
        stream.println("ChronoStream " + VERSION);
        stream.println();
        stream.println("Usage:");
        stream.println("  chronostream compile <program.chrono>");
        stream.println("  chronostream simulate --log DIR [options]");
        stream.println("      --devices N        devices to simulate (default 3)");
        stream.println("      --events N         samples per device (default 80)");
        stream.println("      --interval-ms N    simulated time per sample (default 250)");
        stream.println("      --seed N           deterministic seed (default 42)");
        stream.println("      --lateness-ms N    max out-of-order timestamp shift (default 750)");
        stream.println("  chronostream replay --program FILE --log DIR [options]");
        stream.println("      --from N           inclusive event-time lower bound (default 0)");
        stream.println("      --to N             exclusive event-time upper bound (default max)");
        stream.println("      --out DIR          output directory (default out)");
        stream.println("      --lateness-ms N    allowed lateness (default 0)");
        stream.println("  chronostream demo [--out DIR] [--seed N]");
        stream.println("  chronostream prune --log DIR [options]");
        stream.println("      --retention-age-ms N       delete sealed segments older than N ms");
        stream.println("      --retention-max-bytes N    delete oldest segments above N bytes");
        stream.println("  chronostream serve --log DIR [options]");
        stream.println("      --bind HOST        bind address (default 127.0.0.1)");
        stream.println("      --tcp-port N       TCP port (default 7000, 0 for ephemeral)");
        stream.println("      --udp-port N       UDP port (default 7001, 0 for ephemeral)");
        stream.println("      --max-frame N      maximum wire frame bytes (default 1048576)");
        stream.println("      --queue N          ingest queue capacity (default 10000)");
        stream.println("      --retention-age-ms N       delete sealed segments older than N ms");
        stream.println("      --retention-max-bytes N    delete oldest segments above N bytes");
        stream.println("      --retention-interval-ms N  retention check interval (default 60000)");
        stream.println("      --ops-port N       health/metrics port (0 disabled unless set)");
        stream.println("      --ops-bind HOST    health/metrics bind address (default 127.0.0.1)");
        stream.println("      --program FILE     run the DSL live and serve the web UI");
        stream.println("      --http-port N      live UI/SSE port (default 8080, 0 for ephemeral)");
        stream.println("      --http-bind HOST   live UI/SSE bind address (default 127.0.0.1)");
        stream.println("      --out DIR          also write live results below DIR");
        stream.println("      --lateness-ms N    live allowed lateness (default 750)");
        stream.println("      --simulate         feed synthetic devices into the live engine");
        stream.println("      --simulate-devices N       synthetic devices (default 3)");
        stream.println("      --simulate-interval-ms N   synthetic step interval (default 250)");
        stream.println("  chronostream help");
        stream.println("  chronostream version");
    }

    private record Generation(
            Path logDirectory,
            long appended,
            long minTimestamp,
            long maxTimestamp,
            long recordCount) {
    }
}
