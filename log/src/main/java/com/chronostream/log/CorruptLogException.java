package com.chronostream.log;

/**
 * Raised when a segment contains data that cannot be accepted as a valid log
 * record and is not a recoverable torn tail.
 *
 * <p>Torn tails in the newest segment are truncated on startup. Corruption in
 * an older, already sealed segment is treated as fatal because silently
 * dropping confirmed history would break replay guarantees.</p>
 */
public class CorruptLogException extends java.io.IOException {

    /**
     * Creates an exception with a descriptive message.
     *
     * @param message detail message
     */
    public CorruptLogException(String message) {
        super(message);
    }

    /**
     * Creates an exception with a descriptive message and cause.
     *
     * @param message detail message
     * @param cause   underlying cause
     */
    public CorruptLogException(String message, Throwable cause) {
        super(message, cause);
    }
}
