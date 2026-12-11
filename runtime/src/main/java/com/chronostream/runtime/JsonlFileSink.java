package com.chronostream.runtime;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;

/**
 * Writes deterministic newline-delimited JSON to a UTF-8 file.
 *
 * <p>The destination is truncated when the sink is created, so a replay replaces
 * previous output rather than appending to it.</p>
 */
public final class JsonlFileSink implements ResultSink {

    private final Path path;
    private final BufferedWriter writer;
    private boolean closed;

    /**
     * Opens and truncates a result file.
     *
     * @param path destination file
     * @throws IOException when the parent directory or file cannot be created
     */
    public JsonlFileSink(Path path) throws IOException {
        Objects.requireNonNull(path, "path must not be null");
        this.path = path.toAbsolutePath().normalize();
        Path parent = this.path.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        this.writer = Files.newBufferedWriter(
                this.path,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE);
    }

    /**
     * Returns the absolute destination path.
     *
     * @return result file path
     */
    public Path path() {
        return path;
    }

    @Override
    public void accept(OutputRecord record) throws IOException {
        Objects.requireNonNull(record, "record must not be null");
        if (closed) {
            throw new IOException("sink is closed: " + path);
        }
        writer.write(record.toJsonLine());
        writer.write('\n');
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            writer.close();
        }
    }
}
