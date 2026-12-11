package com.chronostream.runtime;

/**
 * Deterministic execution limits and lateness policy.
 *
 * @param allowedLatenessMillis how long a window stays open after its nominal end
 * @param maxWindowsPerEvent    maximum windows one event may contribute to
 * @param maxOpenWindows        maximum simultaneous open windows per pipeline
 */
public record RuntimeConfig(
        long allowedLatenessMillis,
        int maxWindowsPerEvent,
        int maxOpenWindows) {

    /**
     * Validates the configuration.
     */
    public RuntimeConfig {
        if (allowedLatenessMillis < 0) {
            throw new IllegalArgumentException(
                    "allowedLatenessMillis must be non-negative, got " + allowedLatenessMillis);
        }
        if (maxWindowsPerEvent <= 0) {
            throw new IllegalArgumentException(
                    "maxWindowsPerEvent must be positive, got " + maxWindowsPerEvent);
        }
        if (maxOpenWindows <= 0) {
            throw new IllegalArgumentException(
                    "maxOpenWindows must be positive, got " + maxOpenWindows);
        }
    }

    /**
     * Returns zero-lateness defaults with bounded window fan-out and memory.
     *
     * @return default configuration
     */
    public static RuntimeConfig defaults() {
        return new RuntimeConfig(0, 10_000, 100_000);
    }
}
