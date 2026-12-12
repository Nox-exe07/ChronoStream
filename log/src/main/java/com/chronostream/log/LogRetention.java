package com.chronostream.log;

import java.time.Duration;
import java.util.Objects;

/**
 * Retention policy for sealed log segments.
 *
 * <p>Age is measured against the newest event timestamp in the log, not the
 * wall clock. This keeps replay and demo behaviour predictable when historical
 * data is loaded. The active (newest) segment is never removed, even when it
 * exceeds the configured limits by itself.</p>
 *
 * @param maxAge   maximum age of a sealed segment; zero disables age retention
 * @param maxBytes maximum total bytes to retain; zero disables size retention
 */
public record LogRetention(Duration maxAge, long maxBytes) {

    /** Policy that never removes segments. */
    public static final LogRetention DISABLED = new LogRetention(Duration.ZERO, 0L);

    /**
     * Validates the policy.
     */
    public LogRetention {
        Objects.requireNonNull(maxAge, "maxAge must not be null");
        if (maxAge.isNegative()) {
            throw new IllegalArgumentException("maxAge must be non-negative");
        }
        if (maxBytes < 0) {
            throw new IllegalArgumentException("maxBytes must be non-negative, got " + maxBytes);
        }
    }

    /**
     * Returns a policy that never removes segments.
     *
     * @return disabled policy
     */
    public static LogRetention disabled() {
        return DISABLED;
    }

    /**
     * Returns whether at least one retention limit is active.
     *
     * @return {@code true} when age or size retention is enabled
     */
    public boolean enabled() {
        return maxAgeMillis() > 0L || maxBytes > 0L;
    }

    /**
     * Returns the age limit in milliseconds.
     *
     * @return age limit, or zero when disabled
     */
    public long maxAgeMillis() {
        return maxAge.toMillis();
    }
}
