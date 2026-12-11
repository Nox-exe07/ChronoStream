package com.chronostream.ingest;

import java.time.Duration;
import java.util.Objects;

/**
 * Configuration for {@link IngestServer}.
 *
 * <p>Ports may be {@code 0} to request an ephemeral port; the server exposes the
 * actual bound ports after construction. {@code maxFrameBytes} is the maximum
 * wire message size (excluding the TCP length prefix).</p>
 *
 * @param bindHost        interface to bind, for example {@code 127.0.0.1} or {@code 0.0.0.0}
 * @param tcpPort         TCP listen port, or {@code 0} for an ephemeral port
 * @param udpPort         UDP listen port, or {@code 0} for an ephemeral port
 * @param maxFrameBytes   maximum accepted wire message size
 * @param queueCapacity   bounded queue between network handlers and the log writer
 * @param shutdownTimeout maximum time to wait for handlers and the writer during close
 */
public record IngestConfig(
        String bindHost,
        int tcpPort,
        int udpPort,
        int maxFrameBytes,
        int queueCapacity,
        Duration shutdownTimeout) {

    /** Default bind host: loopback only. */
    public static final String DEFAULT_BIND_HOST = "127.0.0.1";

    /** Default TCP port. */
    public static final int DEFAULT_TCP_PORT = 7_000;

    /** Default UDP port. */
    public static final int DEFAULT_UDP_PORT = 7_001;

    /** Default maximum wire message size: 1 MiB. */
    public static final int DEFAULT_MAX_FRAME_BYTES = 1024 * 1024;

    /** Default bounded queue capacity. */
    public static final int DEFAULT_QUEUE_CAPACITY = 10_000;

    /** Hard upper bound for configured frame size, protecting against accidental huge buffers. */
    public static final int HARD_MAX_FRAME_BYTES = 64 * 1024 * 1024;

    /** Smallest accepted frame size. */
    public static final int MIN_FRAME_BYTES = 64;

    /**
     * Validates the configuration.
     */
    public IngestConfig {
        Objects.requireNonNull(bindHost, "bindHost must not be null");
        if (bindHost.isBlank()) {
            throw new IllegalArgumentException("bindHost must not be blank");
        }
        if (tcpPort < 0 || tcpPort > 65_535) {
            throw new IllegalArgumentException("tcpPort must be in [0, 65535], got " + tcpPort);
        }
        if (udpPort < 0 || udpPort > 65_535) {
            throw new IllegalArgumentException("udpPort must be in [0, 65535], got " + udpPort);
        }
        if (maxFrameBytes < MIN_FRAME_BYTES || maxFrameBytes > HARD_MAX_FRAME_BYTES) {
            throw new IllegalArgumentException(
                    "maxFrameBytes must be in [" + MIN_FRAME_BYTES + ", " + HARD_MAX_FRAME_BYTES
                            + "], got " + maxFrameBytes);
        }
        if (queueCapacity < 1) {
            throw new IllegalArgumentException("queueCapacity must be >= 1, got " + queueCapacity);
        }
        Objects.requireNonNull(shutdownTimeout, "shutdownTimeout must not be null");
        if (shutdownTimeout.isNegative()) {
            throw new IllegalArgumentException("shutdownTimeout must be non-negative");
        }
    }

    /**
     * Returns the production defaults.
     *
     * @return default ingest configuration
     */
    public static IngestConfig defaults() {
        return new IngestConfig(
                DEFAULT_BIND_HOST,
                DEFAULT_TCP_PORT,
                DEFAULT_UDP_PORT,
                DEFAULT_MAX_FRAME_BYTES,
                DEFAULT_QUEUE_CAPACITY,
                Duration.ofSeconds(5));
    }
}
