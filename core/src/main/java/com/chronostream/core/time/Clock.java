package com.chronostream.core.time;

/**
 * Abstraction over the current time.
 *
 * <p>The ingest server and replay engine receive a {@code Clock} through their
 * constructors. Production code uses {@link SystemClock}; replay always uses a
 * {@link ManualClock} or a fixed clock so that two runs over the same data are
 * byte-identical.</p>
 */
@FunctionalInterface
public interface Clock {

    /**
     * Returns the current time in milliseconds since the Unix epoch.
     *
     * @return current epoch milliseconds
     */
    long nowMillis();
}
