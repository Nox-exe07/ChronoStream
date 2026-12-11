package com.chronostream.simulator;

/**
 * Parameters for one simulated device.
 *
 * <p>The simulator produces two measurements, {@code temp} and
 * {@code vibration}. Temperature follows a linear drift plus Gaussian noise;
 * vibration is Gaussian noise clamped at zero. Fault-injection probabilities
 * control dropouts, duplicate emissions and artificially late event timestamps
 * (out-of-order arrival).</p>
 *
 * @param deviceId                 non-blank device identifier
 * @param baseTemperature          temperature at simulation start
 * @param temperatureSigma         standard deviation of temperature noise
 * @param temperatureDriftPerSecond temperature change per simulated second
 * @param baseVibration            vibration baseline
 * @param vibrationSigma           standard deviation of vibration noise
 * @param dropoutProbability       probability of emitting no event, in {@code [0,1]}
 * @param duplicateProbability     probability of emitting the same event twice, in {@code [0,1]}
 * @param outOfOrderProbability    probability of back-dating a timestamp, in {@code [0,1]}
 * @param maxOutOfOrderMillis      maximum back-dating in milliseconds
 */
public record DeviceProfile(
        String deviceId,
        double baseTemperature,
        double temperatureSigma,
        double temperatureDriftPerSecond,
        double baseVibration,
        double vibrationSigma,
        double dropoutProbability,
        double duplicateProbability,
        double outOfOrderProbability,
        long maxOutOfOrderMillis) {

    /**
     * Validates the profile.
     */
    public DeviceProfile {
        if (deviceId == null || deviceId.isBlank()) {
            throw new IllegalArgumentException("deviceId must not be blank");
        }
        requireFinite(baseTemperature, "baseTemperature");
        requireNonNegativeFinite(temperatureSigma, "temperatureSigma");
        requireFinite(temperatureDriftPerSecond, "temperatureDriftPerSecond");
        requireNonNegativeFinite(baseVibration, "baseVibration");
        requireNonNegativeFinite(vibrationSigma, "vibrationSigma");
        requireProbability(dropoutProbability, "dropoutProbability");
        requireProbability(duplicateProbability, "duplicateProbability");
        requireProbability(outOfOrderProbability, "outOfOrderProbability");
        if (maxOutOfOrderMillis < 0) {
            throw new IllegalArgumentException(
                    "maxOutOfOrderMillis must be non-negative, got " + maxOutOfOrderMillis);
        }
    }

    /**
     * Creates a quiet, well-behaved device profile with small measurement noise.
     *
     * @param deviceId device identifier
     * @return profile with 0.5 temperature sigma, 0.1 vibration sigma and no faults
     */
    public static DeviceProfile of(String deviceId) {
        return new DeviceProfile(deviceId, 20.0, 0.5, 0.01, 1.0, 0.1, 0.0, 0.0, 0.0, 0L);
    }

    /**
     * Returns a copy of this profile with all three fault injectors configured.
     *
     * @param dropoutProbability    probability of dropping a sample
     * @param duplicateProbability  probability of duplicating a sample
     * @param outOfOrderProbability probability of back-dating a sample
     * @param maxOutOfOrderMillis   maximum lateness
     * @return updated profile
     */
    public DeviceProfile withFaults(
            double dropoutProbability,
            double duplicateProbability,
            double outOfOrderProbability,
            long maxOutOfOrderMillis) {
        return new DeviceProfile(
                deviceId,
                baseTemperature,
                temperatureSigma,
                temperatureDriftPerSecond,
                baseVibration,
                vibrationSigma,
                dropoutProbability,
                duplicateProbability,
                outOfOrderProbability,
                maxOutOfOrderMillis);
    }

    /**
     * Returns a copy of this profile with different baseline measurements.
     *
     * @param newBaseTemperature new temperature baseline
     * @param newBaseVibration   new vibration baseline
     * @return updated profile
     */
    public DeviceProfile withBaselines(double newBaseTemperature, double newBaseVibration) {
        return new DeviceProfile(
                deviceId,
                newBaseTemperature,
                temperatureSigma,
                temperatureDriftPerSecond,
                newBaseVibration,
                vibrationSigma,
                dropoutProbability,
                duplicateProbability,
                outOfOrderProbability,
                maxOutOfOrderMillis);
    }

    /**
     * Returns a copy of this profile with different noise and drift parameters.
     *
     * @param newTemperatureSigma          temperature noise standard deviation
     * @param newTemperatureDriftPerSecond temperature drift per second
     * @param newVibrationSigma            vibration noise standard deviation
     * @return updated profile
     */
    public DeviceProfile withNoise(
            double newTemperatureSigma,
            double newTemperatureDriftPerSecond,
            double newVibrationSigma) {
        return new DeviceProfile(
                deviceId,
                baseTemperature,
                newTemperatureSigma,
                newTemperatureDriftPerSecond,
                baseVibration,
                newVibrationSigma,
                dropoutProbability,
                duplicateProbability,
                outOfOrderProbability,
                maxOutOfOrderMillis);
    }

    private static void requireFinite(double value, String name) {
        if (!Double.isFinite(value)) {
            throw new IllegalArgumentException(name + " must be finite, got " + value);
        }
    }

    private static void requireNonNegativeFinite(double value, String name) {
        requireFinite(value, name);
        if (value < 0.0) {
            throw new IllegalArgumentException(name + " must be non-negative, got " + value);
        }
    }

    private static void requireProbability(double value, String name) {
        if (!Double.isFinite(value) || value < 0.0 || value > 1.0) {
            throw new IllegalArgumentException(name + " must be in [0,1], got " + value);
        }
    }
}
