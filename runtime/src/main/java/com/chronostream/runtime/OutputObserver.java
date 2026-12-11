package com.chronostream.runtime;

/**
 * Receives every result after it has been accepted by its pipeline sink.
 */
@FunctionalInterface
interface OutputObserver {

    /**
     * Observes one emitted record.
     *
     * @param record emitted record
     */
    void record(OutputRecord record);
}
