package com.chronostream.runtime;

import com.chronostream.dsl.Pipeline;

import java.io.IOException;

/**
 * Creates one sink per compiled pipeline.
 */
@FunctionalInterface
public interface SinkFactory {

    /**
     * Creates a sink for a pipeline.
     *
     * @param pipeline pipeline whose sink declaration should be honoured
     * @return non-null sink
     * @throws IOException when the sink cannot be created
     */
    ResultSink create(Pipeline pipeline) throws IOException;
}
