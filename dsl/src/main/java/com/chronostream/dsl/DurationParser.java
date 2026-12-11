package com.chronostream.dsl;

import java.util.Locale;

/**
 * Parses integer durations such as {@code 500ms}, {@code 10s}, {@code 5m} or {@code 1h}.
 */
final class DurationParser {

    private DurationParser() {
    }

    record Parsed(long millis, String code, String error) {

        boolean ok() {
            return error == null;
        }
    }

    static Parsed parse(String text) {
        if (text == null || text.isBlank()) {
            return new Parsed(1, DiagnosticCodes.NON_POSITIVE_DURATION, "duration must not be blank");
        }
        String normalized = text.toLowerCase(Locale.ROOT);
        long multiplier;
        String number;
        if (normalized.endsWith("ms")) {
            multiplier = 1;
            number = normalized.substring(0, normalized.length() - 2);
        } else if (normalized.endsWith("s")) {
            multiplier = 1_000;
            number = normalized.substring(0, normalized.length() - 1);
        } else if (normalized.endsWith("m")) {
            multiplier = 60_000;
            number = normalized.substring(0, normalized.length() - 1);
        } else if (normalized.endsWith("h")) {
            multiplier = 3_600_000;
            number = normalized.substring(0, normalized.length() - 1);
        } else {
            return new Parsed(1, DiagnosticCodes.NON_POSITIVE_DURATION,
                    "duration must end with ms, s, m or h: " + text);
        }

        long value;
        try {
            value = Long.parseLong(number);
        } catch (NumberFormatException e) {
            return new Parsed(1, DiagnosticCodes.DURATION_OVERFLOW,
                    "duration is too large: " + text);
        }
        if (value <= 0) {
            return new Parsed(1, DiagnosticCodes.NON_POSITIVE_DURATION,
                    "duration must be positive: " + text);
        }
        try {
            return new Parsed(Math.multiplyExact(value, multiplier), null, null);
        } catch (ArithmeticException e) {
            return new Parsed(1, DiagnosticCodes.DURATION_OVERFLOW,
                    "duration overflows milliseconds: " + text);
        }
    }
}
