package com.chronostream.cli;

final class CliExecutionException extends RuntimeException {

    CliExecutionException(String message) {
        super(message);
    }

    CliExecutionException(String message, Throwable cause) {
        super(message, cause);
    }
}
