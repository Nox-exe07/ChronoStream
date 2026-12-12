package com.chronostream.cli;

import com.chronostream.ingest.IngestStats;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/**
 * Small loopback HTTP surface for health checks and ingest metrics.
 *
 * <p>Only the JDK HTTP server is used, so the CLI remains dependency-free.</p>
 */
final class OpsHttpServer implements AutoCloseable {

    private final HttpServer server;
    private final ExecutorService executor;
    private final Supplier<IngestStats> statsSupplier;
    private final String bindHost;

    OpsHttpServer(String bindHost, int port, Supplier<IngestStats> statsSupplier) throws IOException {
        this.bindHost = Objects.requireNonNull(bindHost, "bindHost must not be null");
        this.statsSupplier = Objects.requireNonNull(statsSupplier, "statsSupplier must not be null");
        this.server = HttpServer.create(new InetSocketAddress(bindHost, port), 0);
        this.executor = Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("chronostream-ops-", 0).factory());
        this.server.setExecutor(executor);
        this.server.createContext("/healthz", this::handleHealth);
        this.server.createContext("/readyz", this::handleReadiness);
        this.server.createContext("/metrics", this::handleMetrics);
        this.server.createContext("/stats", this::handleStats);
    }

    void start() {
        server.start();
    }

    int port() {
        return server.getAddress().getPort();
    }

    String url() {
        String host = bindHost.contains(":") ? "[" + bindHost + "]" : bindHost;
        return "http://" + host + ":" + port();
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        if (!allowGet(exchange)) {
            return;
        }
        respond(exchange, 200, "application/json; charset=utf-8", "{\"status\":\"ok\"}");
    }

    private void handleReadiness(HttpExchange exchange) throws IOException {
        if (!allowGet(exchange)) {
            return;
        }
        IngestStats stats = statsSupplier.get();
        int status = stats.running() ? 200 : 503;
        respond(exchange, status, "application/json; charset=utf-8",
                "{\"status\":\"" + (stats.running() ? "ready" : "not_ready")
                        + "\",\"running\":" + stats.running() + "}");
    }

    private void handleStats(HttpExchange exchange) throws IOException {
        if (!allowGet(exchange)) {
            return;
        }
        IngestStats stats = statsSupplier.get();
        String failure = stats.failureMessage() == null
                ? "null"
                : CliJson.quote(stats.failureMessage());
        String body = "{"
                + "\"running\":" + stats.running() + ","
                + "\"framesReceived\":" + stats.framesReceived() + ","
                + "\"eventsDecoded\":" + stats.eventsDecoded() + ","
                + "\"eventsEnqueued\":" + stats.eventsEnqueued() + ","
                + "\"eventsAppended\":" + stats.eventsAppended() + ","
                + "\"eventsDropped\":" + stats.eventsDropped() + ","
                + "\"invalidFrames\":" + stats.invalidFrames() + ","
                + "\"ioErrors\":" + stats.ioErrors() + ","
                + "\"activeTcpConnections\":" + stats.activeTcpConnections() + ","
                + "\"queueDepth\":" + stats.queueDepth() + ","
                + "\"failureMessage\":" + failure
                + "}";
        respond(exchange, 200, "application/json; charset=utf-8", body);
    }

    private void handleMetrics(HttpExchange exchange) throws IOException {
        if (!allowGet(exchange)) {
            return;
        }
        IngestStats stats = statsSupplier.get();
        StringBuilder body = new StringBuilder(512);
        metric(body, "chronostream_ingest_frames_received_total", "counter",
                "Complete TCP frames and UDP datagrams received", stats.framesReceived());
        metric(body, "chronostream_ingest_events_decoded_total", "counter",
                "Events that passed wire and payload validation", stats.eventsDecoded());
        metric(body, "chronostream_ingest_events_enqueued_total", "counter",
                "Events admitted to the ingest queue", stats.eventsEnqueued());
        metric(body, "chronostream_ingest_events_appended_total", "counter",
                "Events written to the event sink", stats.eventsAppended());
        metric(body, "chronostream_ingest_events_dropped_total", "counter",
                "Events dropped by backpressure or failure", stats.eventsDropped());
        metric(body, "chronostream_ingest_invalid_frames_total", "counter",
                "Frames rejected during validation", stats.invalidFrames());
        metric(body, "chronostream_ingest_io_errors_total", "counter",
                "Socket, framing or sink I/O errors", stats.ioErrors());
        metric(body, "chronostream_ingest_active_tcp_connections", "gauge",
                "Open TCP client connections", stats.activeTcpConnections());
        metric(body, "chronostream_ingest_queue_depth", "gauge",
                "Events waiting for the writer", stats.queueDepth());
        metric(body, "chronostream_ingest_running", "gauge",
                "1 when the ingest server is accepting events", stats.running() ? 1 : 0);
        respond(exchange, 200, "text/plain; version=0.0.4; charset=utf-8", body.toString());
    }

    private static void metric(
            StringBuilder body, String name, String type, String help, long value) {
        body.append("# HELP ").append(name).append(' ').append(help).append('\n');
        body.append("# TYPE ").append(name).append(' ').append(type).append('\n');
        body.append(name).append(' ').append(value).append('\n');
    }

    private static boolean allowGet(HttpExchange exchange) throws IOException {
        if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            return true;
        }
        exchange.getResponseHeaders().set("Allow", "GET");
        respond(exchange, 405, "text/plain; charset=utf-8", "method not allowed\n");
        return false;
    }

    private static void respond(HttpExchange exchange, int status, String contentType, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(bytes);
        }
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
