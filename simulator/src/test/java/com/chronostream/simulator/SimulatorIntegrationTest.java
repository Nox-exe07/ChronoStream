package com.chronostream.simulator;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.core.time.ManualClock;
import com.chronostream.ingest.IngestConfig;
import com.chronostream.ingest.IngestServer;
import com.chronostream.log.LogRecord;
import com.chronostream.log.SegmentedLog;
import com.chronostream.simulator.client.TcpEventClient;
import com.chronostream.simulator.client.UdpEventClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class SimulatorIntegrationTest {

    private static final String HOST = "127.0.0.1";
    private static final int MAX_FRAME = 4_096;

    @TempDir
    Path directory;

    @Test
    void simulatorsFeedTcpAndUdpIngestIntoTheLog() throws Exception {
        IngestConfig ingestConfig = new IngestConfig(HOST, 0, 0, MAX_FRAME, 1_024, Duration.ofSeconds(3));
        try (SegmentedLog log = SegmentedLog.open(directory);
                IngestServer server = new IngestServer(log, ingestConfig);
                TcpEventClient tcp = new TcpEventClient(HOST, server.tcpPort(), MAX_FRAME);
                UdpEventClient udp = new UdpEventClient(HOST, server.udpPort(), MAX_FRAME)) {

            ManualClock clock = new ManualClock(1_000_000L);
            DeviceSimulator tcpDevice = new DeviceSimulator(
                    DeviceProfile.of("tcp-device").withFaults(0.2, 0.2, 0.3, 500L),
                    clock,
                    7L);
            DeviceSimulator udpDevice = new DeviceSimulator(
                    DeviceProfile.of("udp-device").withNoise(0.4, 0.05, 0.2).withFaults(0.1, 0.1, 0.2, 300L),
                    clock,
                    11L);

            int sent = 0;
            for (int tick = 0; tick < 100; tick++) {
                clock.advanceMillis(100L);
                for (SensorEvent event : tcpDevice.nextEvents()) {
                    tcp.send(event);
                    sent++;
                }
                for (SensorEvent event : udpDevice.nextEvents()) {
                    udp.send(event);
                    sent++;
                }
                if (tick % 10 == 0) {
                    Thread.sleep(2L);
                }
            }

            int expected = sent;
            await("all simulated events appended", () -> server.stats().eventsAppended() == expected);

            assertEquals(expected, log.recordCount());
            assertEquals(expected, server.stats().eventsDecoded());
            assertEquals(0L, server.stats().eventsDropped());
            assertTrue(server.stats().running());

            List<LogRecord> records = log.readAll();
            assertEquals(expected, records.size());
            Set<String> devices = records.stream()
                    .map(LogRecord::deviceId)
                    .collect(Collectors.toSet());
            assertEquals(Set.of("tcp-device", "udp-device"), devices);
            for (LogRecord record : records) {
                Map<String, Double> measurements = record.toSensorEvent().measurements();
                assertEquals(Set.of(DeviceSimulator.TEMP, DeviceSimulator.VIBRATION), measurements.keySet());
                assertTrue(measurements.values().stream().allMatch(Double::isFinite));
                assertTrue(record.timestampMillis() >= 0L);
            }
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
}
