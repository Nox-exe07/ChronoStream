package com.chronostream.simulator;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.core.time.ManualClock;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DeviceSimulatorTest {

    @Test
    void sameSeedAndClockProduceIdenticalStreams() {
        DeviceProfile profile = DeviceProfile.of("device-1")
                .withFaults(0.2, 0.2, 0.3, 500L);
        ManualClock firstClock = new ManualClock(1_000L);
        ManualClock secondClock = new ManualClock(1_000L);
        DeviceSimulator first = new DeviceSimulator(profile, firstClock, 123L);
        DeviceSimulator second = new DeviceSimulator(profile, secondClock, 123L);

        for (int i = 0; i < 100; i++) {
            firstClock.advanceMillis(100L);
            secondClock.advanceMillis(100L);
            assertEquals(first.nextEvents(), second.nextEvents());
        }
    }

    @Test
    void dropoutsEmitNoEvents() {
        DeviceProfile profile = DeviceProfile.of("d").withFaults(1.0, 0.0, 0.0, 0L);
        DeviceSimulator simulator = new DeviceSimulator(profile, new ManualClock(0L), 7L);

        assertTrue(simulator.nextEvents().isEmpty());
    }

    @Test
    void duplicatesEmitTheSameEventTwice() {
        DeviceProfile profile = DeviceProfile.of("d").withFaults(0.0, 1.0, 0.0, 0L);
        DeviceSimulator simulator = new DeviceSimulator(profile, new ManualClock(0L), 7L);

        List<SensorEvent> events = simulator.nextEvents();
        assertEquals(2, events.size());
        assertEquals(events.get(0), events.get(1));
    }

    @Test
    void temperatureDriftsAndVibrationStaysAtBaselineWithoutNoise() {
        DeviceProfile profile = DeviceProfile.of("d")
                .withBaselines(20.0, 1.0)
                .withNoise(0.0, 0.5, 0.0);
        ManualClock clock = new ManualClock(1_000L);
        DeviceSimulator simulator = new DeviceSimulator(profile, clock, 1L);

        clock.advanceMillis(4_000L);
        SensorEvent event = simulator.nextEvents().get(0);

        assertEquals(22.0, event.requireMeasurement(DeviceSimulator.TEMP), 1e-9);
        assertEquals(1.0, event.requireMeasurement(DeviceSimulator.VIBRATION), 1e-9);
        assertEquals(5_000L, event.timestampMillis());
    }

    @Test
    void outOfOrderFaultBackDatesTimestamps() {
        DeviceProfile profile = DeviceProfile.of("d")
                .withNoise(0.0, 0.0, 0.0)
                .withFaults(0.0, 0.0, 1.0, 5_000L);
        ManualClock clock = new ManualClock(100_000L);
        DeviceSimulator simulator = new DeviceSimulator(profile, clock, 42L);
        List<Long> timestamps = new ArrayList<>();

        for (int i = 0; i < 200; i++) {
            clock.advanceMillis(100L);
            List<SensorEvent> events = simulator.nextEvents();
            assertEquals(1, events.size());
            long now = clock.nowMillis();
            long timestamp = events.get(0).timestampMillis();
            assertTrue(timestamp <= now - 1L, "timestamp should be back-dated");
            assertTrue(timestamp >= now - 5_000L, "timestamp should respect maximum lateness");
            timestamps.add(timestamp);
        }

        boolean inversion = IntStream.range(1, timestamps.size())
                .anyMatch(i -> timestamps.get(i) < timestamps.get(i - 1));
        assertTrue(inversion, "expected at least one out-of-order timestamp");
    }

    @Test
    void vibrationIsNeverNegative() {
        DeviceProfile profile = DeviceProfile.of("d")
                .withBaselines(20.0, 0.0)
                .withNoise(0.0, 0.0, 100.0);
        ManualClock clock = new ManualClock(0L);
        DeviceSimulator simulator = new DeviceSimulator(profile, clock, 3L);

        for (int i = 0; i < 500; i++) {
            clock.advanceMillis(10L);
            for (SensorEvent event : simulator.nextEvents()) {
                double vibration = event.requireMeasurement(DeviceSimulator.VIBRATION);
                assertTrue(vibration >= 0.0);
                assertTrue(Double.isFinite(vibration));
                assertTrue(Double.isFinite(event.requireMeasurement(DeviceSimulator.TEMP)));
            }
        }
    }

    @Test
    void timestampsComeFromTheInjectedClock() {
        DeviceProfile profile = DeviceProfile.of("d");
        ManualClock clock = new ManualClock(12_345L);
        DeviceSimulator simulator = new DeviceSimulator(profile, clock, 1L);

        SensorEvent event = simulator.nextEvents().get(0);
        assertEquals(12_345L, event.timestampMillis());
        assertEquals("d", event.deviceId());
        assertNotNull(event.measurement(DeviceSimulator.TEMP));
        assertNotNull(event.measurement(DeviceSimulator.VIBRATION));
    }

    @Test
    void profileCopiesPreserveOtherSettings() {
        DeviceProfile base = DeviceProfile.of("d");
        DeviceProfile faults = base.withFaults(0.1, 0.2, 0.3, 400L);
        assertEquals(0.1, faults.dropoutProbability());
        assertEquals(0.2, faults.duplicateProbability());
        assertEquals(0.3, faults.outOfOrderProbability());
        assertEquals(400L, faults.maxOutOfOrderMillis());
        assertEquals(base.baseTemperature(), faults.baseTemperature());

        DeviceProfile baselines = base.withBaselines(30.0, 2.0);
        assertEquals(30.0, baselines.baseTemperature());
        assertEquals(2.0, baselines.baseVibration());

        DeviceProfile noise = base.withNoise(1.5, 0.25, 0.75);
        assertEquals(1.5, noise.temperatureSigma());
        assertEquals(0.25, noise.temperatureDriftPerSecond());
        assertEquals(0.75, noise.vibrationSigma());
    }

    @Test
    void rejectsInvalidProfiles() {
        assertThrows(IllegalArgumentException.class, () -> DeviceProfile.of(" "));
        assertThrows(IllegalArgumentException.class, () -> DeviceProfile.of(null));
        assertThrows(IllegalArgumentException.class,
                () -> new DeviceProfile("d", Double.NaN, 1.0, 0.0, 1.0, 1.0, 0.0, 0.0, 0.0, 0L));
        assertThrows(IllegalArgumentException.class,
                () -> new DeviceProfile("d", 20.0, -1.0, 0.0, 1.0, 1.0, 0.0, 0.0, 0.0, 0L));
        assertThrows(IllegalArgumentException.class,
                () -> new DeviceProfile("d", 20.0, 1.0, 0.0, -1.0, 1.0, 0.0, 0.0, 0.0, 0L));
        assertThrows(IllegalArgumentException.class,
                () -> new DeviceProfile("d", 20.0, 1.0, 0.0, 1.0, 1.0, -0.1, 0.0, 0.0, 0L));
        assertThrows(IllegalArgumentException.class,
                () -> new DeviceProfile("d", 20.0, 1.0, 0.0, 1.0, 1.0, 0.0, 1.1, 0.0, 0L));
        assertThrows(IllegalArgumentException.class,
                () -> new DeviceProfile("d", 20.0, 1.0, 0.0, 1.0, 1.0, 0.0, 0.0, Double.NaN, 0L));
        assertThrows(IllegalArgumentException.class,
                () -> new DeviceProfile("d", 20.0, 1.0, 0.0, 1.0, 1.0, 0.0, 0.0, 0.0, -1L));
        assertThrows(NullPointerException.class,
                () -> new DeviceSimulator(null, new ManualClock(0L), 1L));
        assertThrows(NullPointerException.class,
                () -> new DeviceSimulator(DeviceProfile.of("d"), null, 1L));
    }
}
