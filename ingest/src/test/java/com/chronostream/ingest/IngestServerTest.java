package com.chronostream.ingest;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.log.LogRecord;
import com.chronostream.log.SegmentedLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class IngestServerTest {

    private static final int MAX_FRAME = 4_096;
    private static final String HOST = "127.0.0.1";

    @TempDir
    Path directory;

    private static IngestConfig config(int queueCapacity) {
        return new IngestConfig(HOST, 0, 0, MAX_FRAME, queueCapacity, Duration.ofSeconds(3));
    }

    private static SensorEvent event(String deviceId, long timestampMillis, double temp) {
        return new SensorEvent(deviceId, timestampMillis, Map.of("temp", temp, "vibration", 1.0));
    }

    private static void sendTcp(int port, SensorEvent... events) throws IOException {
        try (Socket socket = new Socket(HOST, port);
                DataOutputStream output =
                        new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {
            for (SensorEvent event : events) {
                WireProtocol.writeFrame(output, event, MAX_FRAME);
            }
            output.flush();
        }
    }

    private static void sendUdp(int port, SensorEvent... events) throws IOException {
        try (DatagramSocket socket = new DatagramSocket()) {
            InetAddress loopback = InetAddress.getLoopbackAddress();
            for (SensorEvent event : events) {
                byte[] message = WireProtocol.encode(event);
                socket.send(new DatagramPacket(message, message.length, loopback, port));
            }
        }
    }

    private static void sendRawTcp(int port, byte[] message) throws IOException {
        try (Socket socket = new Socket(HOST, port);
                DataOutputStream output =
                        new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {
            output.writeInt(message.length);
            output.write(message);
            output.flush();
        }
    }

    private static void await(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10);
        }
        fail("timed out waiting for " + description);
    }

    @Test
    void acceptsTcpAndUdpEventsAndAppendsToLog() throws Exception {
        try (SegmentedLog log = SegmentedLog.open(directory);
                IngestServer server = new IngestServer(log, config(256))) {
            sendTcp(server.tcpPort(),
                    event("tcp-1", 1_000L, 20.0),
                    event("tcp-1", 2_000L, 21.0));
            sendUdp(server.udpPort(),
                    event("udp-1", 3_000L, 22.0),
                    event("udp-1", 4_000L, 23.0));

            await("all events appended", () -> server.stats().eventsAppended() == 4L);

            assertEquals(4L, log.recordCount());
            assertEquals(4L, server.stats().framesReceived());
            assertEquals(4L, server.stats().eventsDecoded());
            assertEquals(0L, server.stats().invalidFrames());
            assertEquals(0L, server.stats().eventsDropped());
            assertTrue(server.stats().running());

            List<LogRecord> records = log.readAll();
            assertEquals(Set.of("tcp-1", "udp-1"),
                    records.stream().map(LogRecord::deviceId).collect(Collectors.toSet()));
            assertEquals(Set.of(1_000L, 2_000L, 3_000L, 4_000L),
                    records.stream().map(LogRecord::timestampMillis).collect(Collectors.toSet()));
            for (LogRecord record : records) {
                assertTrue(record.toSensorEvent().measurement("vibration").isPresent());
            }
        }
    }

    @Test
    void rejectsInvalidTcpFrameAndKeepsServing() throws Exception {
        try (SegmentedLog log = SegmentedLog.open(directory);
                IngestServer server = new IngestServer(log, config(64))) {
            sendRawTcp(server.tcpPort(), new byte[]{1, 2, 3, 4, 5});
            await("invalid TCP frame counted", () -> server.stats().invalidFrames() >= 1L);

            sendTcp(server.tcpPort(), event("tcp-2", 1_000L, 20.0));
            await("valid TCP event appended", () -> server.stats().eventsAppended() == 1L);
            assertEquals(1L, log.recordCount());
            assertTrue(server.stats().running());
        }
    }

    @Test
    void rejectsInvalidUdpDatagramAndKeepsServing() throws Exception {
        try (SegmentedLog log = SegmentedLog.open(directory);
                IngestServer server = new IngestServer(log, config(64))) {
            try (DatagramSocket socket = new DatagramSocket()) {
                byte[] garbage = {9, 8, 7, 6};
                socket.send(new DatagramPacket(
                        garbage, garbage.length, InetAddress.getLoopbackAddress(), server.udpPort()));
            }
            await("invalid UDP datagram counted", () -> server.stats().invalidFrames() >= 1L);

            sendUdp(server.udpPort(), event("udp-2", 2_000L, 21.0));
            await("valid UDP event appended", () -> server.stats().eventsAppended() == 1L);
            assertEquals(1L, log.recordCount());
            assertTrue(server.stats().running());
        }
    }

    @Test
    void dropsUdpEventsWhenTheBoundedQueueIsFull() throws Exception {
        BlockingSink sink = new BlockingSink();
        try (IngestServer server = new IngestServer(sink, config(1))) {
            sendUdp(server.udpPort(), event("udp-3", 1_000L, 20.0));
            assertTrue(sink.firstAppend.await(5, TimeUnit.SECONDS), "writer did not enter sink");

            for (int i = 0; i < 10; i++) {
                sendUdp(server.udpPort(), event("udp-3", 2_000L + i, 21.0 + i));
            }
            await("all datagrams decoded", () -> server.stats().eventsDecoded() == 11L);

            assertTrue(server.stats().eventsDropped() >= 1L,
                    "expected UDP queue-full drops, stats=" + server.stats());
            assertEquals(2L, server.stats().eventsEnqueued());

            sink.release.countDown();
            await("queued events appended", () -> server.stats().eventsAppended() == 2L);
            assertEquals(2, sink.appends.get());
            assertEquals(2L, server.stats().eventsEnqueued());
            assertTrue(server.stats().eventsDropped() >= 9L);
        } finally {
            sink.release.countDown();
        }
    }

    @Test
    void treatsSinkFailureAsFatalAndReportsIt() throws Exception {
        EventSink failing = event -> {
            throw new IOException("simulated disk failure");
        };
        try (IngestServer server = new IngestServer(failing, config(16))) {
            sendUdp(server.udpPort(), event("udp-4", 1_000L, 20.0));
            await("fatal failure reported", () -> server.stats().failureMessage() != null);

            IngestStats stats = server.stats();
            assertFalse(stats.running());
            assertTrue(stats.failureMessage().contains("simulated disk failure"));
            assertTrue(stats.ioErrors() >= 1L);
            assertEquals(0L, stats.eventsAppended());
        }
    }

    @Test
    void closeIsIdempotentAndStopsTheServer() throws Exception {
        IngestServer server = new IngestServer(event -> {
        }, config(16));
        assertTrue(server.stats().running());
        server.close();
        server.close();
        assertFalse(server.stats().running());
    }

    @Test
    void bindsEphemeralPorts() throws Exception {
        try (IngestServer server = new IngestServer(event -> {
        }, config(16))) {
            assertTrue(server.tcpPort() > 0);
            assertTrue(server.udpPort() > 0);
        }
    }

    private static final class BlockingSink implements EventSink {

        private final CountDownLatch firstAppend = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicInteger appends = new AtomicInteger();

        @Override
        public void append(SensorEvent event) throws IOException {
            appends.incrementAndGet();
            firstAppend.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted while blocked in test sink", e);
            }
        }
    }
}
