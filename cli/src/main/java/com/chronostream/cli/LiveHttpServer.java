package com.chronostream.cli;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Serves the bundled web UI and a server-sent event stream for live engines.
 *
 * <p>Only JDK APIs are used, so the shaded CLI jar stays dependency-free.</p>
 */
final class LiveHttpServer implements AutoCloseable {

    private static final Set<String> STATIC_PATHS =
            Set.of("/", "/index.html", "/styles.css", "/app.js", "/favicon.svg");
    private static final Map<String, String> CONTENT_TYPES = Map.of(
            "/index.html", "text/html; charset=utf-8",
            "/styles.css", "text/css; charset=utf-8",
            "/app.js", "text/javascript; charset=utf-8",
            "/favicon.svg", "image/svg+xml");

    private final HttpServer server;
    private final ExecutorService executor;
    private final LiveHub hub;
    private final String bindHost;

    LiveHttpServer(String bindHost, int port, LiveHub hub) throws IOException {
        this.bindHost = Objects.requireNonNull(bindHost, "bindHost must not be null");
        this.hub = Objects.requireNonNull(hub, "hub must not be null");
        this.server = HttpServer.create(new InetSocketAddress(bindHost, port), 0);
        this.executor = Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("chronostream-live-", 0).factory());
        this.server.setExecutor(executor);
        this.server.createContext("/api/events", this::handleEvents);
        this.server.createContext("/api/stats", this::handleStats);
        this.server.createContext("/healthz", this::handleHealth);
        this.server.createContext("/readyz", this::handleReadiness);
        this.server.createContext("/metrics", this::handleMetrics);
        this.server.createContext("/", this::handleStatic);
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

    private void handleEvents(HttpExchange exchange) throws IOException {
        if (!allowGet(exchange)) {
            return;
        }
        LiveHub.Client client = hub.subscribe();
        exchange.getResponseHeaders().set("Content-Type", "text/event-stream; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-cache");
        exchange.getResponseHeaders().set("Connection", "keep-alive");
        exchange.getResponseHeaders().set("X-Accel-Buffering", "no");
        exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
        exchange.sendResponseHeaders(200, 0);
        try (OutputStream output = exchange.getResponseBody()) {
            write(output, ": connected\n\n");
            while (!client.isClosed()) {
                String message = client.poll(15, TimeUnit.SECONDS);
                if (message == null) {
                    write(output, ": keep-alive\n\n");
                } else {
                    write(output, message);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException ignored) {
            // The browser disconnected.
        } finally {
            hub.unsubscribe(client);
        }
    }

    private void handleStats(HttpExchange exchange) throws IOException {
        if (!allowGet(exchange)) {
            return;
        }
        respond(exchange, 200, "application/json; charset=utf-8", hub.statsJson());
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
        boolean running = hub.running();
        respond(exchange, running ? 200 : 503, "application/json; charset=utf-8",
                "{\"status\":\"" + (running ? "ready" : "not_ready")
                        + "\",\"live\":" + running + "}");
    }

    private void handleMetrics(HttpExchange exchange) throws IOException {
        if (!allowGet(exchange)) {
            return;
        }
        StringBuilder body = new StringBuilder(256);
        metric(body, "chronostream_live_events_received_total", "counter",
                "Input events fanned out to live subscribers", hub.eventsReceived());
        metric(body, "chronostream_live_results_emitted_total", "counter",
                "Output records emitted by live pipelines", hub.resultsEmitted());
        metric(body, "chronostream_live_subscribers", "gauge",
                "Open server-sent event subscriptions", hub.subscriberCount());
        respond(exchange, 200, "text/plain; version=0.0.4; charset=utf-8", body.toString());
    }

    private void handleStatic(HttpExchange exchange) throws IOException {
        if (!allowGet(exchange)) {
            return;
        }
        String path = exchange.getRequestURI().getPath();
        if (!STATIC_PATHS.contains(path)) {
            respond(exchange, 404, "text/plain; charset=utf-8", "not found\n");
            return;
        }
        String resource = path.equals("/") ? "/web/index.html" : "/web" + path;
        try (InputStream input = LiveHttpServer.class.getResourceAsStream(resource)) {
            if (input == null) {
                respond(exchange, 404, "text/plain; charset=utf-8", "not found\n");
                return;
            }
            byte[] bytes = input.readAllBytes();
            String contentType = CONTENT_TYPES.getOrDefault(
                    path.equals("/") ? "/index.html" : path, "application/octet-stream");
            exchange.getResponseHeaders().set("Content-Type", contentType);
            exchange.getResponseHeaders().set("Cache-Control", "no-cache");
            exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(bytes);
            }
        }
    }

    private static void write(OutputStream output, String text) throws IOException {
        output.write(text.getBytes(StandardCharsets.UTF_8));
        output.flush();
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
