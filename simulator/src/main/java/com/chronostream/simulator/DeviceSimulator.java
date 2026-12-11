package com.chronostream.simulator;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.core.time.Clock;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;

/**
 * Deterministic software sensor with configurable fault injection.
 *
 * <p>Each call to {@link #nextEvents()} samples the injected {@link Clock} and
 * returns zero, one or two events:</p>
 * <ul>
 *   <li>dropout: zero events;</li>
 *   <li>duplicate: the same event twice;</li>
 *   <li>out-of-order: the timestamp is back-dated by a random amount, while
 *       the event is still emitted now, so event-time order differs from
 *       arrival order.</li>
 * </ul>
 *
 * <p>All randomness comes from one seeded {@link Random}. Given the same seed
 * and the same clock movements, a simulator produces the same event stream,
 * which keeps replay and tests reproducible.</p>
 */
public final class DeviceSimulator {

    /** Measurement name for temperature. */
    public static final String TEMP = "temp";

    /** Measurement name for vibration. */
    public static final String VIBRATION = "vibration";

    private final DeviceProfile profile;
    private final Clock clock;
    private final Random random;
    private final long startMillis;

    /**
     * Creates a simulator.
     *
     * @param profile device profile
     * @param clock   injected clock used for event timestamps
     * @param seed    deterministic random seed
     */
    public DeviceSimulator(DeviceProfile profile, Clock clock, long seed) {
        this.profile = Objects.requireNonNull(profile, "profile must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.random = new Random(seed);
        this.startMillis = clock.nowMillis();
    }

    /**
     * Returns the device profile.
     *
     * @return profile
     */
    public DeviceProfile profile() {
        return profile;
    }

    /**
     * Samples the device at the clock's current time.
     *
     * @return immutable list containing zero, one or two events
     */
    public List<SensorEvent> nextEvents() {
        long nowMillis = clock.nowMillis();
        if (draw() < profile.dropoutProbability()) {
            return List.of();
        }

        double elapsedSeconds = (nowMillis - startMillis) / 1_000.0;
        double temperature = profile.baseTemperature()
                + profile.temperatureDriftPerSecond() * elapsedSeconds
                + gaussian() * profile.temperatureSigma();
        double vibration = Math.max(0.0,
                profile.baseVibration() + gaussian() * profile.vibrationSigma());

        long timestamp = nowMillis;
        if (profile.maxOutOfOrderMillis() > 0 && draw() < profile.outOfOrderProbability()) {
            long lateness = 1 + random.nextLong(profile.maxOutOfOrderMillis());
            timestamp = Math.max(0L, nowMillis - lateness);
        }

        SensorEvent event = new SensorEvent(
                profile.deviceId(),
                timestamp,
                Map.of(TEMP, temperature, VIBRATION, vibration));

        if (draw() < profile.duplicateProbability()) {
            return List.of(event, event);
        }
        return List.of(event);
    }

    private double gaussian() {
        return random.nextGaussian();
    }

    private double draw() {
        return random.nextDouble();
    }
}
