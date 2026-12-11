package com.chronostream.ingest;

/**
 * One point-in-time snapshot of ingest counters.
 *
 * <p>Counters are monotonic except {@code activeTcpConnections} and
 * {@code queueDepth}, which describe the current state. A non-null
 * {@code failureMessage} means the log writer failed and the server stopped
 * accepting new data.</p>
 *
 * @param framesReceived        complete TCP frames or UDP datagrams received
 * @param eventsDecoded         frames that passed wire and event validation
 * @param eventsEnqueued        events admitted to the bounded queue
 * @param eventsAppended        events successfully written to the sink
 * @param eventsDropped         events rejected because the queue was full or the server failed
 * @param invalidFrames         frames rejected by wire or event validation
 * @param ioErrors              socket, framing or sink I/O failures
 * @param activeTcpConnections  currently open TCP client connections
 * @param queueDepth            events waiting for the writer
 * @param running               whether the server is accepting and has not failed
 * @param failureMessage        fatal failure description, or {@code null}
 */
public record IngestStats(
        long framesReceived,
        long eventsDecoded,
        long eventsEnqueued,
        long eventsAppended,
        long eventsDropped,
        long invalidFrames,
        long ioErrors,
        int activeTcpConnections,
        int queueDepth,
        boolean running,
        String failureMessage) {
}
