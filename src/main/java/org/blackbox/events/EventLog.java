package org.blackbox.events;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;

/**
 * Bounded in-memory log of notable broker events (broker failures, leader
 * elections, ISR changes, rebalances, errors). Events are also written to the
 * application log. Thread-safe.
 */
public final class EventLog {

    private static final Logger log = LoggerFactory.getLogger(EventLog.class);

    public enum Severity { INFO, WARN, ERROR }

    public enum Category { BROKER, CONTROLLER, REPLICATION, CONSUMER, STORAGE, TOPIC, METADATA }

    public record ClusterEvent(
            long id,
            long timestamp,
            String brokerId,
            Severity severity,
            Category category,
            String type,
            String message
    ) {
    }

    private final String brokerId;
    private final int capacity;
    private final Deque<ClusterEvent> events = new ArrayDeque<>();
    private long nextId = 1;

    public EventLog(String brokerId, int capacity) {
        this.brokerId = brokerId;
        this.capacity = capacity;
    }

    public ClusterEvent record(Severity severity, Category category, String type, String message) {
        ClusterEvent event;
        synchronized (this) {
            event = new ClusterEvent(nextId++, System.currentTimeMillis(), brokerId, severity, category, type, message);
            events.addLast(event);
            while (events.size() > capacity) {
                events.removeFirst();
            }
        }
        switch (severity) {
            case ERROR -> log.error("[{}] {}", type, message);
            case WARN -> log.warn("[{}] {}", type, message);
            default -> log.info("[{}] {}", type, message);
        }
        return event;
    }

    public ClusterEvent info(Category category, String type, String message) {
        return record(Severity.INFO, category, type, message);
    }

    public ClusterEvent warn(Category category, String type, String message) {
        return record(Severity.WARN, category, type, message);
    }

    public ClusterEvent error(Category category, String type, String message) {
        return record(Severity.ERROR, category, type, message);
    }

    /** Most recent events, newest last. */
    public synchronized List<ClusterEvent> recent(int limit) {
        List<ClusterEvent> result = new ArrayList<>(Math.min(limit, events.size()));
        Iterator<ClusterEvent> iterator = events.descendingIterator();
        while (iterator.hasNext() && result.size() < limit) {
            result.add(iterator.next());
        }
        return result.reversed();
    }

    public synchronized int size() {
        return events.size();
    }
}
