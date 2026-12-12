package com.chronostream.cli;

import com.chronostream.core.event.SensorEvent;
import com.chronostream.runtime.OutputRecord;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Fan-out hub for live input events and engine output records.
 *
 * <p>Each subscriber gets a bounded queue so a slow browser cannot apply
 * backpressure to the ingest writer. A small replay history lets a browser that
 * connects a moment late still render recent activity.</p>
 */
final class LiveHub implements AutoCloseable {

    private static final int CLIENT_QUEUE_CAPACITY = 512;
    private static final int HISTORY_CAPACITY = 240;

    private final Object lock = new Object();
    private final Set<Client> clients = new HashSet<>();
    private final Deque<String> history = new ArrayDeque<>(HISTORY_CAPACITY);
    private final AtomicLong eventsReceived = new AtomicLong();
    private final AtomicLong resultsEmitted = new AtomicLong();
    private volatile boolean closed;

    void publishInput(SensorEvent event) {
        StringBuilder json = new StringBuilder(128);
        json.append("{\"deviceId\":").append(CliJson.quote(event.deviceId()));
        json.append(",\"timestampMillis\":").append(event.timestampMillis());
        json.append(",\"measurements\":{");
        boolean first = true;
        for (Map.Entry<String, Double> entry : event.measurements().entrySet()) {
            if (!first) {
                json.append(',');
            }
            first = false;
            json.append(CliJson.quote(entry.getKey())).append(':').append(entry.getValue());
        }
        json.append("}}");
        eventsReceived.incrementAndGet();
        publish("input", json.toString());
    }

    void publishResult(OutputRecord record) {
        resultsEmitted.incrementAndGet();
        publish("result", record.toJsonLine());
    }

    Client subscribe() {
        Client client = new Client();
        synchronized (lock) {
            if (closed) {
                client.close();
                return client;
            }
            for (String message : history) {
                client.offer(message);
            }
            clients.add(client);
        }
        return client;
    }

    void unsubscribe(Client client) {
        synchronized (lock) {
            clients.remove(client);
        }
        client.close();
    }

    int subscriberCount() {
        synchronized (lock) {
            return clients.size();
        }
    }

    long eventsReceived() {
        return eventsReceived.get();
    }

    long resultsEmitted() {
        return resultsEmitted.get();
    }

    boolean running() {
        return !closed;
    }

    String statsJson() {
        synchronized (lock) {
            return "{"
                    + "\"live\":" + !closed + ","
                    + "\"eventsReceived\":" + eventsReceived.get() + ","
                    + "\"resultsEmitted\":" + resultsEmitted.get() + ","
                    + "\"subscribers\":" + clients.size()
                    + "}";
        }
    }

    private void publish(String event, String data) {
        String message = "event: " + event + "\ndata: " + data + "\n\n";
        synchronized (lock) {
            if (closed) {
                return;
            }
            history.addLast(message);
            if (history.size() > HISTORY_CAPACITY) {
                history.removeFirst();
            }
            clients.removeIf(client -> {
                if (client.offer(message)) {
                    return false;
                }
                client.close();
                return true;
            });
        }
    }

    @Override
    public void close() {
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            for (Client client : clients) {
                client.close();
            }
            clients.clear();
            history.clear();
        }
    }

    static final class Client {

        private final BlockingQueue<String> messages =
                new ArrayBlockingQueue<>(CLIENT_QUEUE_CAPACITY);
        private volatile boolean closed;

        String poll(long timeout, TimeUnit unit) throws InterruptedException {
            return messages.poll(timeout, unit);
        }

        boolean isClosed() {
            return closed;
        }

        void close() {
            closed = true;
        }

        private boolean offer(String message) {
            return !closed && messages.offer(message);
        }
    }
}
