package com.chronostream.simulator.client;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.ingest.WireFormatException;
import com.chronostream.ingest.WireProtocol;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.util.Objects;

/**
 * Datagram client for UDP ingest.
 *
 * <p>Each event becomes exactly one datagram. UDP offers no delivery feedback;
 * the ingest gateway drops datagrams when its bounded queue is full.</p>
 */
public final class UdpEventClient implements EventSender {

    private final DatagramSocket socket;
    private final InetAddress address;
    private final int port;
    private final int maxFrameBytes;
    private boolean closed;

    /**
     * Creates a UDP client bound to an ephemeral local port.
     *
     * @param host          server host
     * @param port          server UDP port
     * @param maxFrameBytes maximum outgoing message size
     * @throws IOException when the host cannot be resolved or the socket cannot be created
     */
    public UdpEventClient(String host, int port, int maxFrameBytes) throws IOException {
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
        this.address = InetAddress.getByName(host);
        this.socket = new DatagramSocket();
        this.port = port;
        this.maxFrameBytes = maxFrameBytes;
    }

    /**
     * Sends one event as one datagram.
     *
     * @param event event to send
     * @throws IOException when the client is closed, the event is too large or the send fails
     */
    @Override
    public synchronized void send(SensorEvent event) throws IOException {
        if (closed) {
            throw new IllegalStateException("client is closed");
        }
        byte[] message = WireProtocol.encode(event);
        if (message.length > maxFrameBytes) {
            throw new WireFormatException(
                    "message length " + message.length + " exceeds maximum " + maxFrameBytes);
        }
        socket.send(new DatagramPacket(message, message.length, address, port));
    }

    /**
     * Closes the socket. Idempotent.
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        socket.close();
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
