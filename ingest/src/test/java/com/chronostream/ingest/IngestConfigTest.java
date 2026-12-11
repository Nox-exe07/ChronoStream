package com.chronostream.ingest;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class IngestConfigTest {

    @Test
    void defaultsAreUsable() {
        IngestConfig defaults = IngestConfig.defaults();
        assertEquals("127.0.0.1", defaults.bindHost());
        assertEquals(7_000, defaults.tcpPort());
        assertEquals(7_001, defaults.udpPort());
        assertEquals(1024 * 1024, defaults.maxFrameBytes());
        assertEquals(10_000, defaults.queueCapacity());
        assertEquals(Duration.ofSeconds(5), defaults.shutdownTimeout());
    }

    @Test
    void acceptsEphemeralPortsAndCustomQueue() {
        IngestConfig config = new IngestConfig("0.0.0.0", 0, 0, 4_096, 1, Duration.ZERO);
        assertEquals(0, config.tcpPort());
        assertEquals(0, config.udpPort());
        assertEquals(1, config.queueCapacity());
    }

    @Test
    void rejectsInvalidConfiguration() {
        assertThrows(IllegalArgumentException.class,
                () -> new IngestConfig(" ", 0, 0, 4_096, 1, Duration.ZERO));
        assertThrows(NullPointerException.class,
                () -> new IngestConfig(null, 0, 0, 4_096, 1, Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> new IngestConfig("127.0.0.1", -1, 0, 4_096, 1, Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> new IngestConfig("127.0.0.1", 0, 70_000, 4_096, 1, Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> new IngestConfig("127.0.0.1", 0, 0, 8, 1, Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> new IngestConfig("127.0.0.1", 0, 0, IngestConfig.HARD_MAX_FRAME_BYTES + 1, 1,
                        Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> new IngestConfig("127.0.0.1", 0, 0, 4_096, 0, Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> new IngestConfig("127.0.0.1", 0, 0, 4_096, 1, Duration.ofMillis(-1)));
        assertThrows(NullPointerException.class,
                () -> new IngestConfig("127.0.0.1", 0, 0, 4_096, 1, null));
    }
}
