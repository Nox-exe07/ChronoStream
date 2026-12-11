package com.chronostream.dsl;

import java.util.Objects;

/**
 * Destination for emitted pipeline results.
 */
public sealed interface SinkSpec {

    /**
     * Returns the source range of the sink declaration.
     *
     * @return source span
     */
    SourceSpan span();

    /**
     * Append to the write-ahead log.
     *
     * @param span source span
     */
    record Log(SourceSpan span) implements SinkSpec {

        /**
         * Validates the sink.
         */
        public Log {
            Objects.requireNonNull(span, "span must not be null");
        }
    }

    /**
     * Write to standard output.
     *
     * @param span source span
     */
    record Stdout(SourceSpan span) implements SinkSpec {

        /**
         * Validates the sink.
         */
        public Stdout {
            Objects.requireNonNull(span, "span must not be null");
        }
    }

    /**
     * Write newline-delimited records to a file.
     *
     * @param path non-blank destination path
     * @param span source span
     */
    record File(String path, SourceSpan span) implements SinkSpec {

        /**
         * Validates the sink.
         */
        public File {
            if (path == null || path.isBlank()) {
                throw new IllegalArgumentException("path must not be blank");
            }
            Objects.requireNonNull(span, "span must not be null");
        }
    }
}
