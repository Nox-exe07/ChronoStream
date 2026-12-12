package com.chronostream.cli;

import com.chronostream.ingest.IngestStats;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OpsHttpServerTest {

    private static IngestStats stats(boolean running, String failure) {
        return new IngestStats(
                10L, 9L, 8L, 7L, 1L, 2L, 3L, 4, 5, running, failure);
    }

    private static HttpResponse<String> get(OpsHttpServer server, String path) throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        HttpRequest request = HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + server.port() + path)).GET().build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void servesHealthReadinessStatsAndMetrics() throws Exception {
        AtomicReference<IngestStats> stats = new AtomicReference<>(stats(true, null));
        try (OpsHttpServer server = new OpsHttpServer("127.0.0.1", 0, stats::get)) {
            server.start();

            HttpResponse<String> health = get(server, "/healthz");
            assertEquals(200, health.statusCode());
            assertTrue(health.body().contains("\"status\":\"ok\""));

            HttpResponse<String> ready = get(server, "/readyz");
            assertEquals(200, ready.statusCode());
            assertTrue(ready.body().contains("\"status\":\"ready\""));

            HttpResponse<String> statsResponse = get(server, "/stats");
            assertEquals(200, statsResponse.statusCode());
            assertTrue(statsResponse.body().contains("\"eventsAppended\":7"));
            assertTrue(statsResponse.body().contains("\"failureMessage\":null"));

            HttpResponse<String> metrics = get(server, "/metrics");
            assertEquals(200, metrics.statusCode());
            assertTrue(metrics.body().contains("chronostream_ingest_frames_received_total 10"));
            assertTrue(metrics.body().contains("chronostream_ingest_running 1"));
            assertTrue(metrics.body().contains("# TYPE chronostream_ingest_queue_depth gauge"));

            stats.set(stats(false, "disk \"full\"\n"));
            HttpResponse<String> notReady = get(server, "/readyz");
            assertEquals(503, notReady.statusCode());
            assertTrue(notReady.body().contains("\"status\":\"not_ready\""));

            HttpResponse<String> failedStats = get(server, "/stats");
            assertTrue(failedStats.body().contains("\"failureMessage\":\"disk \\\"full\\\"\\n\""));
        }
    }

    @Test
    void rejectsNonGetRequests() throws Exception {
        try (OpsHttpServer server = new OpsHttpServer(
                "127.0.0.1", 0, () -> stats(true, null))) {
            server.start();
            HttpClient client = HttpClient.newHttpClient();
            HttpRequest request = HttpRequest.newBuilder(
                    URI.create("http://127.0.0.1:" + server.port() + "/healthz"))
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build();
            HttpResponse<String> response =
                    client.send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(405, response.statusCode());
            assertEquals("GET", response.headers().firstValue("Allow").orElse(""));
        }
    }
}
