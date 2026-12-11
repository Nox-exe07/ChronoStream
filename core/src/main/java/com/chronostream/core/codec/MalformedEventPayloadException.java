package com.chronostream.core.codec;

/**
 * Raised when a serialized sensor payload cannot be decoded safely.
 *
 * <p>The exception is unchecked because payloads are produced by this codec;
 * encountering a malformed payload indicates corruption or a programming error,
 * not an expected I/O condition.</p>
 */
public class MalformedEventPayloadException extends RuntimeException {

    /**
     * Creates an exception with a descriptive message.
     *
     * @param message detail message
     */
    public MalformedEventPayloadException(String message) {
        super(message);
    }

    /**
     * Creates an exception with a descriptive message and cause.
     *
     * @param message detail message
     * @param cause   underlying cause
     */
    public MalformedEventPayloadException(String message, Throwable cause) {
        super(message, cause);
    }
}
