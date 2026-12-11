package com.chronostream.runtime;

/**
 * Raised when a validated program cannot be executed safely.
 */
public class PipelineExecutionException extends RuntimeException {

    /**
     * Creates an exception with a message.
     *
     * @param message failure description
     */
    public PipelineExecutionException(String message) {
        super(message);
    }

    /**
     * Creates an exception with a message and cause.
     *
     * @param message failure description
     * @param cause   underlying failure
     */
    public PipelineExecutionException(String message, Throwable cause) {
        super(message, cause);
    }
}
