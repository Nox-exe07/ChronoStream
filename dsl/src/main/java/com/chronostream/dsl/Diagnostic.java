package com.chronostream.dsl;

import java.util.Objects;

/**
 * A single compiler diagnostic with a stable code and source location.
 *
 * @param severity diagnostic severity
 * @param code     stable machine-readable code, for example {@code TYPE_MISMATCH}
 * @param message  human-readable explanation
 * @param span     source range
 */
public record Diagnostic(DiagnosticSeverity severity, String code, String message, SourceSpan span) {

    /**
     * Validates the diagnostic.
     */
    public Diagnostic {
        Objects.requireNonNull(severity, "severity must not be null");
        if (code == null || code.isBlank()) {
            throw new IllegalArgumentException("code must not be blank");
        }
        if (message == null || message.isBlank()) {
            throw new IllegalArgumentException("message must not be blank");
        }
        Objects.requireNonNull(span, "span must not be null");
    }

    /**
     * Returns whether this diagnostic prevents compilation.
     *
     * @return {@code true} for errors
     */
    public boolean isError() {
        return severity == DiagnosticSeverity.ERROR;
    }

    /**
     * Formats the diagnostic for logs and exception messages.
     *
     * @return single-line representation
     */
    public String format() {
        return severity + " " + code + " at " + span.start().line() + ":" + span.start().column()
                + " - " + message;
    }
}
