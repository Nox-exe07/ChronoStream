package com.chronostream.dsl;

import java.util.List;
import java.util.Objects;

/**
 * Thrown when a DSL document contains one or more errors.
 */
public final class DslException extends RuntimeException {

    private final List<Diagnostic> diagnostics;

    /**
     * Creates an exception from a non-empty diagnostic list.
     *
     * @param diagnostics diagnostics collected by the compiler
     */
    public DslException(List<Diagnostic> diagnostics) {
        super(buildMessage(diagnostics));
        Objects.requireNonNull(diagnostics, "diagnostics must not be null");
        if (diagnostics.isEmpty()) {
            throw new IllegalArgumentException("diagnostics must not be empty");
        }
        this.diagnostics = List.copyOf(diagnostics);
    }

    /**
     * Returns every diagnostic, including warnings.
     *
     * @return immutable diagnostic list
     */
    public List<Diagnostic> diagnostics() {
        return diagnostics;
    }

    private static String buildMessage(List<Diagnostic> diagnostics) {
        Objects.requireNonNull(diagnostics, "diagnostics must not be null");
        List<Diagnostic> errors = diagnostics.stream().filter(Diagnostic::isError).toList();
        String first = errors.stream().limit(3).map(Diagnostic::format).reduce((a, b) -> a + "; " + b)
                .orElse("no error details");
        return "DSL compilation failed with " + errors.size() + " error(s): " + first;
    }
}
