package com.chronostream.ingest;

import java.io.IOException;

/**
 * Raised when an ingest frame violates the wire protocol.
 *
 * <p>This is an {@link IOException} so connection handlers can treat malformed
 * client input like any other transport failure and close the connection
 * without exposing a separate exception hierarchy.</p>
 */
public class WireFormatException extends IOException {

    /**
     * Creates an exception with a descriptive message.
     *
     * @param message detail message
     */
    public WireFormatException(String message) {
        super(message);
    }

    /**
     * Creates an exception with a descriptive message and cause.
     *
     * @param message detail message
     * @param cause   underlying cause
     */
    public WireFormatException(String message, Throwable cause) {
        super(message, cause);
    }
}
