package com.chronostream.cli;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.runtime.OutputField;
import com.chronostream.runtime.OutputRecord;
import com.chronostream.runtime.RuntimeValue;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LiveHttpServerTest {

    private static HttpResponse<String> get(LiveHttpServer server, String path) throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        HttpRequest request = HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + server.port() + path)).GET().build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void servesStaticUiStatsAndLiveEvents() throws Exception {
        LiveHub hub = new LiveHub();
        try (LiveHttpServer server = new LiveHttpServer("127.0.0.1", 0, hub)) {
            server.start();

            HttpResponse<String> index = get(server, "/");
            assertEquals(200, index.statusCode());
            assertTrue(index.body().contains("ChronoStream"));

            HttpResponse<String> css = get(server, "/styles.css");
            assertEquals(200, css.statusCode());
            assertTrue(css.body().contains(":root"));

            HttpResponse<String> stats = get(server, "/api/stats");
            assertEquals(200, stats.statusCode());
            assertTrue(stats.body().contains("\"live\":true"));

            HttpClient client = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(5)).build();
            HttpRequest request = HttpRequest.newBuilder(
                    URI.create("http://127.0.0.1:" + server.port() + "/api/events"))
                    .GET().build();
            HttpResponse<InputStream> response =
                    client.send(request, HttpResponse.BodyHandlers.ofInputStream());
            assertEquals(200, response.statusCode());
            assertEquals("text/event-stream; charset=utf-8",
                    response.headers().firstValue("Content-Type").orElse(""));

            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
                assertEquals(": connected", reader.readLine());
                assertEquals("", reader.readLine());

                hub.publishInput(new SensorEvent(
                        "sensor-01", 1_700_000_000_000L, Map.of("temp", 72.5, "vibration", 1.4)));
                assertEquals("event: input", reader.readLine());
                String input = reader.readLine();
                assertTrue(input.startsWith("data: {"));
                assertTrue(input.contains("\"deviceId\":\"sensor-01\""));
                assertTrue(input.contains("\"temp\":72.5"));
                assertEquals("", reader.readLine());

                hub.publishResult(new OutputRecord(
                        "high_temp_alerts", 1_700_000_000_000L, 1_700_000_010_000L,
                        List.of(new OutputField("avg_temp", RuntimeValue.numberOrNull(74.25)))));
                assertEquals("event: result", reader.readLine());
                String result = reader.readLine();
                assertTrue(result.contains("\"pipeline\":\"high_temp_alerts\""));
                assertTrue(result.contains("\"avg_temp\":74.25"));
                assertEquals("", reader.readLine());
            }

            HttpResponse<String> missing = get(server, "/missing.js");
            assertEquals(404, missing.statusCode());
        }
    }

    @Test
    void rejectsNonGetRequests() throws Exception {
        LiveHub hub = new LiveHub();
        try (LiveHttpServer server = new LiveHttpServer("127.0.0.1", 0, hub)) {
            server.start();
            HttpClient client = HttpClient.newHttpClient();
            HttpRequest request = HttpRequest.newBuilder(
                    URI.create("http://127.0.0.1:" + server.port() + "/api/stats"))
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build();
            HttpResponse<String> response =
                    client.send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(405, response.statusCode());
            assertEquals("GET", response.headers().firstValue("Allow").orElse(""));
        }
    }
}
