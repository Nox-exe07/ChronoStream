package com.chronostream.runtime;

import java.util.ArrayList;
import java.util.List;

/**
 * In-memory sink used by tests and embedding applications.
 */
public final class CollectingSink implements ResultSink {

    private final List<OutputRecord> records = new ArrayList<>();

    @Override
    public void accept(OutputRecord record) {
        records.add(record);
    }

    /**
     * Returns a snapshot of accepted records.
     *
     * @return immutable record list
     */
    public List<OutputRecord> records() {
        return List.copyOf(records);
    }

    /**
     * Returns the number of accepted records.
     *
     * @return record count
     */
    public int size() {
        return records.size();
    }
}
