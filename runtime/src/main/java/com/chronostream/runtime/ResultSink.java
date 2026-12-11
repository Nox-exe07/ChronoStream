package com.chronostream.runtime;

import java.io.IOException;

/**
 * Destination for deterministic result records.
 */
@FunctionalInterface
public interface ResultSink extends AutoCloseable {

    /**
     * Writes one result record.
     *
     * @param record record to write
     * @throws IOException when the record cannot be written
     */
    void accept(OutputRecord record) throws IOException;

    /**
     * Flushes and releases resources. The default implementation does nothing.
     *
     * @throws IOException when the sink cannot be closed
     */
    @Override
    default void close() throws IOException {
    }
}
