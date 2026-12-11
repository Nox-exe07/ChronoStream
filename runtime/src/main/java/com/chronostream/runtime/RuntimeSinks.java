package com.chronostream.runtime;

import com.chronostream.dsl.Pipeline;
import com.chronostream.dsl.SinkSpec;

import java.io.IOException;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Standard sink factories for in-memory, stdout and filesystem execution.
 */
public final class RuntimeSinks {

    private RuntimeSinks() {
    }

    /**
     * Sends every pipeline to one collecting sink.
     *
     * @param sink collecting sink
     * @return shared sink factory
     */
    public static SinkFactory collecting(CollectingSink sink) {
        Objects.requireNonNull(sink, "sink must not be null");
        return pipeline -> sink;
    }

    /**
     * Writes every pipeline to standard output.
     *
     * @return stdout sink factory
     */
    public static SinkFactory stdout() {
        return pipeline -> new StdoutSink(System.out);
    }

    /**
     * Writes results below a directory. {@code log} sinks become
     * {@code <pipeline>.ndjson}; {@code stdout} remains stdout; relative file
     * paths are resolved against the directory.
     *
     * @param directory output directory
     * @return directory-backed sink factory
     */
    public static SinkFactory directory(Path directory) {
        Objects.requireNonNull(directory, "directory must not be null");
        return new DirectorySinkFactory(directory.toAbsolutePath().normalize());
    }

    private static final class DirectorySinkFactory implements SinkFactory {

        private final Path directory;
        private final Set<Path> claimed = new HashSet<>();

        private DirectorySinkFactory(Path directory) {
            this.directory = directory;
        }

        @Override
        public synchronized ResultSink create(Pipeline pipeline) throws IOException {
            Objects.requireNonNull(pipeline, "pipeline must not be null");
            Path target = switch (pipeline.sink()) {
                case SinkSpec.Log ignored -> directory.resolve(pipeline.name() + ".ndjson");
                case SinkSpec.Stdout ignored -> null;
                case SinkSpec.File file -> resolve(file.path());
            };
            if (target == null) {
                return new StdoutSink(System.out);
            }
            Path normalized = target.toAbsolutePath().normalize();
            if (!claimed.add(normalized)) {
                throw new IOException("duplicate sink path: " + normalized);
            }
            try {
                return new JsonlFileSink(normalized);
            } catch (IOException | RuntimeException e) {
                claimed.remove(normalized);
                throw e;
            }
        }

        private Path resolve(String path) throws IOException {
            try {
                Path parsed = Path.of(path);
                return parsed.isAbsolute() ? parsed : directory.resolve(parsed);
            } catch (InvalidPathException e) {
                throw new IOException("invalid sink path: " + path, e);
            }
        }
    }
}
