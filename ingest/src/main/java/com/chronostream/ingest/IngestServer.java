package com.chronostream.ingest;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.log.SegmentedLog;

import java.io.BufferedInputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

/**
 * Virtual-thread TCP and UDP ingest gateway.
 *
 * <p>Network handlers validate frames with {@link WireProtocol}, decode them
 * into {@link SensorEvent}s and place them on a bounded queue. One virtual
 * writer thread drains that queue into an {@link EventSink} (normally a
 * {@link SegmentedLog}). This separates network bursts from disk latency.</p>
 *
 * <p>Backpressure policy:</p>
 * <ul>
 *   <li>TCP: a handler blocks on the bounded queue, which naturally slows the
 *       client through TCP flow control.</li>
 *   <li>UDP: a datagram is dropped and counted when the queue is full; there is
 *       no transport-level backpressure for UDP.</li>
 * </ul>
 *
 * <p>Malformed TCP input closes that connection. A failing sink is fatal: the
 * server stops accepting, closes its sockets and records the failure in
 * {@link #stats()}. The server never closes the sink or log it was given.</p>
 */
public final class IngestServer implements AutoCloseable {

    private static final int TCP_BACKLOG = 128;
    private static final int UDP_POLL_TIMEOUT_MILLIS = 250;
    private static final long WRITER_POLL_TIMEOUT_MILLIS = 100;

    private final EventSink sink;
    private final IngestConfig config;
    private final ArrayBlockingQueue<SensorEvent> queue;
    private final Set<Socket> connections = ConcurrentHashMap.newKeySet();

    private final ServerSocket tcpSocket;
    private final DatagramSocket udpSocket;
    private final int boundTcpPort;
    private final int boundUdpPort;
    private final ExecutorService connectionExecutor;

    private final Thread acceptThread;
    private final Thread udpThread;
    private final Thread writerThread;

    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicReference<IOException> fatalFailure = new AtomicReference<>();
    private final LongAdder framesReceived = new LongAdder();
    private final LongAdder eventsDecoded = new LongAdder();
    private final LongAdder eventsEnqueued = new LongAdder();
    private final LongAdder eventsAppended = new LongAdder();
    private final LongAdder eventsDropped = new LongAdder();
    private final LongAdder invalidFrames = new LongAdder();
    private final LongAdder ioErrors = new LongAdder();

    private volatile boolean accepting = true;
    private volatile boolean running = true;

    /**
     * Creates a server backed by a segmented log and starts listening.
     *
     * @param log    destination log; ownership stays with the caller
     * @param config server configuration
     * @throws IOException when a socket cannot be bound or started
     */
    public IngestServer(SegmentedLog log, IngestConfig config) throws IOException {
        this(logSink(Objects.requireNonNull(log, "log must not be null")), config);
    }

    /**
     * Creates a server backed by a custom sink and starts listening. Intended
     * for tests and alternate storage adapters.
     *
     * @param sink   destination for validated events
     * @param config server configuration
     * @throws IOException when a socket cannot be bound or started
     */
    public IngestServer(EventSink sink, IngestConfig config) throws IOException {
        this.sink = Objects.requireNonNull(sink, "sink must not be null");
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.queue = new ArrayBlockingQueue<>(config.queueCapacity());

        ServerSocket tcp = null;
        DatagramSocket udp = null;
        ExecutorService executor = null;
        try {
            InetAddress bindAddress = InetAddress.getByName(config.bindHost());

            tcp = new ServerSocket();
            tcp.setReuseAddress(true);
            tcp.bind(new InetSocketAddress(bindAddress, config.tcpPort()), TCP_BACKLOG);

            udp = new DatagramSocket(null);
            udp.setReuseAddress(true);
            udp.setReceiveBufferSize(Math.max(
                    64 * 1024,
                    Math.min(config.maxFrameBytes() + WireProtocol.FIXED_OVERHEAD_BYTES, 4 * 1024 * 1024)));
            udp.bind(new InetSocketAddress(bindAddress, config.udpPort()));
            udp.setSoTimeout(UDP_POLL_TIMEOUT_MILLIS);

            executor = Executors.newThreadPerTaskExecutor(
                    Thread.ofVirtual().name("chronostream-ingest-conn-", 0).factory());
        } catch (IOException | RuntimeException e) {
            closeQuietly(tcp);
            closeQuietly(udp);
            if (executor != null) {
                executor.shutdownNow();
            }
            throw e;
        }

        this.tcpSocket = tcp;
        this.udpSocket = udp;
        this.boundTcpPort = tcp.getLocalPort();
        this.boundUdpPort = udp.getLocalPort();
        this.connectionExecutor = executor;
        this.acceptThread = Thread.ofVirtual()
                .name("chronostream-ingest-tcp-accept")
                .unstarted(this::acceptLoop);
        this.udpThread = Thread.ofVirtual()
                .name("chronostream-ingest-udp")
                .unstarted(this::udpLoop);
        this.writerThread = Thread.ofVirtual()
                .name("chronostream-ingest-writer")
                .unstarted(this::writerLoop);

        try {
            writerThread.start();
            udpThread.start();
            acceptThread.start();
        } catch (RuntimeException e) {
            accepting = false;
            running = false;
            closeQuietly(tcpSocket);
            closeQuietly(udpSocket);
            connectionExecutor.shutdownNow();
            throw e;
        }
    }

    private static EventSink logSink(SegmentedLog log) {
        return event -> {
            log.append(event);
        };
    }

    /**
     * Returns the actual bound TCP port.
     *
     * @return TCP port, useful when configured with port {@code 0}
     */
    public int tcpPort() {
        return boundTcpPort;
    }

    /**
     * Returns the actual bound UDP port.
     *
     * @return UDP port, useful when configured with port {@code 0}
     */
    public int udpPort() {
        return boundUdpPort;
    }

    /**
     * Returns a consistent-enough snapshot of counters for monitoring.
     *
     * @return current ingest statistics
     */
    public IngestStats stats() {
        IOException failure = fatalFailure.get();
        return new IngestStats(
                framesReceived.sum(),
                eventsDecoded.sum(),
                eventsEnqueued.sum(),
                eventsAppended.sum(),
                eventsDropped.sum(),
                invalidFrames.sum(),
                ioErrors.sum(),
                connections.size(),
                queue.size(),
                !closed.get() && accepting && failure == null,
                failure == null ? null : failure.toString());
    }

    private void acceptLoop() {
        while (accepting) {
            Socket socket;
            try {
                socket = tcpSocket.accept();
            } catch (SocketException e) {
                if (!accepting || tcpSocket.isClosed()) {
                    break;
                }
                ioErrors.increment();
                continue;
            } catch (IOException e) {
                if (!accepting || tcpSocket.isClosed()) {
                    break;
                }
                ioErrors.increment();
                continue;
            }

            try {
                socket.setTcpNoDelay(true);
                connections.add(socket);
                connectionExecutor.execute(() -> handleConnection(socket));
            } catch (IOException | RejectedExecutionException e) {
                connections.remove(socket);
                closeQuietly(socket);
                if (accepting) {
                    ioErrors.increment();
                }
            }
        }
    }

    private void handleConnection(Socket socket) {
        try (Socket client = socket;
                DataInputStream input = new DataInputStream(new BufferedInputStream(client.getInputStream()))) {
            while (accepting && fatalFailure.get() == null) {
                byte[] message;
                try {
                    message = WireProtocol.readFrameBytes(input, config.maxFrameBytes());
                } catch (WireFormatException e) {
                    invalidFrames.increment();
                    break;
                }
                if (message == null) {
                    break;
                }
                framesReceived.increment();

                SensorEvent event;
                try {
                    event = WireProtocol.decode(message, config.maxFrameBytes());
                } catch (WireFormatException e) {
                    invalidFrames.increment();
                    break;
                } catch (RuntimeException e) {
                    invalidFrames.increment();
                    break;
                }
                eventsDecoded.increment();

                try {
                    queue.put(event);
                    eventsEnqueued.increment();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        } catch (IOException e) {
            if (accepting && fatalFailure.get() == null) {
                ioErrors.increment();
            }
        } finally {
            connections.remove(socket);
            closeQuietly(socket);
        }
    }

    private void udpLoop() {
        int bufferSize = config.maxFrameBytes() + 1;
        byte[] buffer = new byte[bufferSize];
        while (accepting) {
            DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
            try {
                udpSocket.receive(packet);
            } catch (SocketTimeoutException e) {
                continue;
            } catch (SocketException e) {
                if (!accepting || udpSocket.isClosed()) {
                    break;
                }
                ioErrors.increment();
                break;
            } catch (IOException e) {
                if (!accepting || udpSocket.isClosed()) {
                    break;
                }
                ioErrors.increment();
                continue;
            }

            framesReceived.increment();
            int length = packet.getLength();
            if (length > config.maxFrameBytes()) {
                invalidFrames.increment();
                continue;
            }

            SensorEvent event;
            try {
                event = WireProtocol.decode(packet.getData(), packet.getOffset(), length, config.maxFrameBytes());
            } catch (WireFormatException e) {
                invalidFrames.increment();
                continue;
            }
            eventsDecoded.increment();

            if (fatalFailure.get() != null) {
                break;
            }
            if (queue.offer(event)) {
                eventsEnqueued.increment();
            } else {
                eventsDropped.increment();
            }
        }
    }

    private void writerLoop() {
        while (fatalFailure.get() == null && (running || !queue.isEmpty())) {
            SensorEvent event;
            try {
                event = queue.poll(WRITER_POLL_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (event == null) {
                continue;
            }
            try {
                sink.append(event);
                eventsAppended.increment();
            } catch (IOException e) {
                fail(e);
            } catch (RuntimeException e) {
                fail(new IOException("event sink failed", e));
            }
        }

        if (fatalFailure.get() != null) {
            eventsDropped.add(queue.size());
            queue.clear();
        }
    }

    private void fail(IOException failure) {
        ioErrors.increment();
        if (fatalFailure.compareAndSet(null, failure)) {
            accepting = false;
            running = false;
            closeQuietly(tcpSocket);
            closeQuietly(udpSocket);
            for (Socket socket : connections) {
                closeQuietly(socket);
            }
            connectionExecutor.shutdownNow();
        }
    }

    /**
     * Stops intake, interrupts connection handlers, drains the bounded queue with
     * the configured timeout, and closes all sockets. Idempotent. The sink and
     * log are not closed.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        accepting = false;
        closeQuietly(tcpSocket);
        closeQuietly(udpSocket);
        for (Socket socket : connections) {
            closeQuietly(socket);
        }

        long timeoutMillis = config.shutdownTimeout().toMillis();
        connectionExecutor.shutdownNow();
        awaitTermination(connectionExecutor, timeoutMillis);

        running = false;
        joinQuietly(acceptThread, timeoutMillis);
        joinQuietly(udpThread, timeoutMillis);
        joinQuietly(writerThread, timeoutMillis);
        if (writerThread.isAlive()) {
            writerThread.interrupt();
            joinQuietly(writerThread, 1_000L);
        }

        for (Socket socket : connections) {
            closeQuietly(socket);
        }
        connections.clear();

        if (!queue.isEmpty()) {
            eventsDropped.add(queue.size());
            queue.clear();
        }
    }

    private static void awaitTermination(ExecutorService executor, long timeoutMillis) {
        try {
            executor.awaitTermination(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void joinQuietly(Thread thread, long timeoutMillis) {
        if (thread == null || thread == Thread.currentThread() || timeoutMillis <= 0L) {
            return;
        }
        try {
            thread.join(timeoutMillis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void closeQuietly(Closeable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (IOException ignored) {
            // Shutdown is best-effort; counters already capture functional errors.
        }
    }

    /**
     * Helper retained for API symmetry with configuration.
     *
     * @return configured shutdown timeout
     */
    public Duration shutdownTimeout() {
        return config.shutdownTimeout();
    }
}
