package com.chronostream.simulator.client;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.ingest.WireProtocol;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.UnknownHostException;
import java.util.Objects;

/**
 * Streaming TCP client for ingest.
 *
 * <p>Frames are length-prefixed and flushed after every send so tests and
 * interactive tools observe prompt delivery. The client is thread-safe.</p>
 */
public final class TcpEventClient implements EventSender {

    private static final int CONNECT_TIMEOUT_MILLIS = 5_000;

    private final Socket socket;
    private final DataOutputStream output;
    private final int maxFrameBytes;
    private boolean closed;

    /**
     * Connects to an ingest gateway.
     *
     * @param host          server host
     * @param port          server TCP port
     * @param maxFrameBytes maximum outgoing message size
     * @throws IOException when the host cannot be resolved or the connection fails
     */
    public TcpEventClient(String host, int port, int maxFrameBytes) throws IOException {
        validate(host, port, maxFrameBytes);
        InetSocketAddress address = new InetSocketAddress(host, port);
        if (address.isUnresolved()) {
            throw new UnknownHostException(host);
        }
        Socket connected = new Socket();
        try {
            connected.connect(address, CONNECT_TIMEOUT_MILLIS);
            connected.setTcpNoDelay(true);
        } catch (IOException e) {
            try {
                connected.close();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
        this.socket = connected;
        this.output = new DataOutputStream(new BufferedOutputStream(connected.getOutputStream()));
        this.maxFrameBytes = maxFrameBytes;
    }

    private static void validate(String host, int port, int maxFrameBytes) {
        Objects.requireNonNull(host, "host must not be null");
        if (host.isBlank()) {
            throw new IllegalArgumentException("host must not be blank");
        }
        if (port < 1 || port > 65_535) {
            throw new IllegalArgumentException("port must be in [1, 65535], got " + port);
        }
        if (maxFrameBytes <= 0) {
            throw new IllegalArgumentException("maxFrameBytes must be positive");
        }
    }

    /**
     * Sends and flushes one event.
     *
     * @param event event to send
     * @throws IOException when the client is closed or the write fails
     */
    @Override
    public synchronized void send(SensorEvent event) throws IOException {
        if (closed) {
            throw new IllegalStateException("client is closed");
        }
        WireProtocol.writeFrame(output, event, maxFrameBytes);
        output.flush();
    }

    /**
     * Closes the connection. Idempotent.
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            output.close();
        } catch (IOException ignored) {
            // Socket close below is the authoritative cleanup.
        }
        try {
            socket.close();
        } catch (IOException ignored) {
            // Nothing useful can be done during close.
        }
    }

    /**
     * Returns whether this client has been closed.
     *
     * @return {@code true} after {@link #close()}
     */
    public synchronized boolean isClosed() {
        return closed;
    }
}
