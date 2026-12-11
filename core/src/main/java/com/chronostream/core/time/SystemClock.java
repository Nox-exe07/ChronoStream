package com.chronostream.core.time;

import java.time.Instant;

/**
 * Wall-clock implementation of {@link Clock}.
 *
 * <p>This is the only production class allowed to read the system clock. Engine,
 * replay and diff code must use the injected clock instead so that results are
 * reproducible.</p>
 */
public final class SystemClock implements Clock {

    /** Shared immutable instance. */
    public static final SystemClock INSTANCE = new SystemClock();

    private SystemClock() {
    }

    @Override
    public long nowMillis() {
        return Instant.now().toEpochMilli();
    }
}
