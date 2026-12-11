package com.chronostream.runtime;

import java.util.Objects;

/**
 * Statistics plus a content digest of every emitted NDJSON line.
 *
 * @param stats        execution counters
 * @param outputSha256 lowercase SHA-256 of all emitted lines, newline-terminated
 */
public record RuntimeReport(RuntimeStats stats, String outputSha256) {

    /**
     * Validates the report.
     */
    public RuntimeReport {
        Objects.requireNonNull(stats, "stats must not be null");
        if (outputSha256 == null || !outputSha256.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("outputSha256 must be a lowercase SHA-256 hex string");
        }
    }
}
