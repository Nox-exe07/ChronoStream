package com.chronostream.runtime;

import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * Writes deterministic newline-delimited JSON to a print stream.
 *
 * <p>Closing this sink flushes but does not close the underlying stream.</p>
 */
public final class StdoutSink implements ResultSink {

    private final PrintStream out;

    /**
     * Creates a sink over the supplied stream.
     *
     * @param out destination stream
     */
    public StdoutSink(PrintStream out) {
        Objects.requireNonNull(out, "out must not be null");
        this.out = out;
    }

    @Override
    public void accept(OutputRecord record) {
        Objects.requireNonNull(record, "record must not be null");
        byte[] line = record.toJsonLine().getBytes(StandardCharsets.UTF_8);
        out.write(line, 0, line.length);
        out.write('\n');
    }

    @Override
    public void close() {
        out.flush();
    }
}
