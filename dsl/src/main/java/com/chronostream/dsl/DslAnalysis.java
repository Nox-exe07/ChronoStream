package com.chronostream.dsl;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Result of analysing a DSL document without throwing.
 *
 * @param diagnostics all syntax, semantic and warning diagnostics
 * @param program     compiled program when no errors are present
 */
public record DslAnalysis(List<Diagnostic> diagnostics, Optional<ChronoProgram> program) {

    /**
     * Validates the analysis.
     */
    public DslAnalysis {
        Objects.requireNonNull(diagnostics, "diagnostics must not be null");
        Objects.requireNonNull(program, "program must not be null");
        diagnostics = List.copyOf(diagnostics);
    }

    /**
     * Returns whether any diagnostic has error severity.
     *
     * @return {@code true} when the document cannot be compiled
     */
    public boolean hasErrors() {
        return diagnostics.stream().anyMatch(Diagnostic::isError);
    }
}
