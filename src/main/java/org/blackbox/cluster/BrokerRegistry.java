package org.blackbox.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Known brokers, their metadata and their health as observed by this broker.
 * Status changes are delivered to listeners outside the registry lock.
 */
public class BrokerRegistry {

    private static final Logger log = LoggerFactory.getLogger(BrokerRegistry.class);

    public enum BrokerStatus {
        /** Responding to heartbeats. */
        ALIVE,
        /** Was reachable before, or has missed heartbeats for longer than the session timeout. */
        UNAVAILABLE,
        /** Configured but not contacted yet. */
        UNKNOWN
    }

    public record BrokerHealth(
            String brokerId,
            BrokerStatus status,
            long lastHeartbeat,
            long statusSince,
            int consecutiveFailures,
            String lastError,
            long metadataVersion,
            long lastLatencyMs
    ) {
    }

    @FunctionalInterface
    public interface StatusListener {
        void onStatusChange(String brokerId, BrokerStatus previous, BrokerStatus current);
    }

    private final Map<String, BrokerMetadata> brokers = new TreeMap<>();
    private final Map<String, BrokerHealth> health = new TreeMap<>();
    private final List<StatusListener> listeners = new CopyOnWriteArrayList<>();

    public void addStatusListener(StatusListener listener) {
        listeners.add(listener);
    }

    /** Registers a broker that was just contacted successfully and marks it alive. */
    public void register(BrokerMetadata metadata) {
        if (metadata == null) {
            throw new IllegalArgumentException("Broker metadata cannot be null");
        }
        BrokerStatus previous;
        synchronized (this) {
            brokers.put(metadata.brokerId(), metadata);
            previous = statusOf(metadata.brokerId());
            BrokerHealth old = health.get(metadata.brokerId());
            long now = System.currentTimeMillis();
            health.put(metadata.brokerId(), new BrokerHealth(
                    metadata.brokerId(), BrokerStatus.ALIVE, now,
                    previous == BrokerStatus.ALIVE && old != null ? old.statusSince() : now,
                    0, null, old == null ? 0 : old.metadataVersion(), old == null ? 0 : old.lastLatencyMs()
            ));
        }
        notifyChange(metadata.brokerId(), previous, BrokerStatus.ALIVE);
    }

    /** Records metadata for a broker without changing its status (new brokers start as UNKNOWN). */
    public void updateMetadata(BrokerMetadata metadata) {
        if (metadata == null) {
            throw new IllegalArgumentException("Broker metadata cannot be null");
        }
        synchronized (this) {
            brokers.put(metadata.brokerId(), metadata);
            health.putIfAbsent(metadata.brokerId(), new BrokerHealth(
                    metadata.brokerId(), BrokerStatus.UNKNOWN, 0, System.currentTimeMillis(), 0, null, 0, 0
            ));
        }
    }

    public void mergeMetadata(Iterable<BrokerMetadata> receivedMetadata) {
        for (BrokerMetadata metadata : receivedMetadata) {
            updateMetadata(metadata);
        }
    }

    /** Records a successful heartbeat. */
    public void markAlive(String brokerId, long metadataVersion, long latencyMs) {
        BrokerStatus previous;
        synchronized (this) {
            requireKnown(brokerId);
            BrokerHealth old = health.get(brokerId);
            previous = old.status();
            long now = System.currentTimeMillis();
            health.put(brokerId, new BrokerHealth(
                    brokerId, BrokerStatus.ALIVE, now,
                    previous == BrokerStatus.ALIVE ? old.statusSince() : now,
                    0, null, metadataVersion, latencyMs
            ));
        }
        notifyChange(brokerId, previous, BrokerStatus.ALIVE);
    }

    /**
     * Records a failed heartbeat. The broker becomes UNAVAILABLE once it has
     * not answered for {@code sessionTimeoutMs} (or immediately if it has never answered).
     */
    public void markFailure(String brokerId, String error, long sessionTimeoutMs) {
        BrokerStatus previous;
        BrokerStatus next;
        synchronized (this) {
            requireKnown(brokerId);
            BrokerHealth old = health.get(brokerId);
            previous = old.status();
            long now = System.currentTimeMillis();
            boolean expired = old.lastHeartbeat() == 0 || now - old.lastHeartbeat() >= sessionTimeoutMs;
            next = previous == BrokerStatus.ALIVE && !expired ? BrokerStatus.ALIVE : BrokerStatus.UNAVAILABLE;
            health.put(brokerId, new BrokerHealth(
                    brokerId, next, old.lastHeartbeat(),
                    next == previous ? old.statusSince() : now,
                    old.consecutiveFailures() + 1, error, old.metadataVersion(), old.lastLatencyMs()
            ));
        }
        notifyChange(brokerId, previous, next);
    }

    public void updateStatus(String brokerId, BrokerStatus status) {
        BrokerStatus previous;
        synchronized (this) {
            requireKnown(brokerId);
            BrokerHealth old = health.get(brokerId);
            previous = old.status();
            long now = System.currentTimeMillis();
            health.put(brokerId, new BrokerHealth(
                    brokerId, status,
                    status == BrokerStatus.ALIVE ? now : old.lastHeartbeat(),
                    status == previous ? old.statusSince() : now,
                    old.consecutiveFailures(), old.lastError(), old.metadataVersion(), old.lastLatencyMs()
            ));
        }
        notifyChange(brokerId, previous, status);
    }

    public synchronized BrokerMetadata getBroker(String brokerId) {
        return brokers.get(brokerId);
    }

    public synchronized Map<String, BrokerMetadata> getAllBrokers() {
        return Map.copyOf(brokers);
    }

    public synchronized BrokerStatus getStatus(String brokerId) {
        BrokerHealth entry = health.get(brokerId);
        return entry == null ? null : entry.status();
    }

    public synchronized Map<String, BrokerStatus> getAllStatuses() {
        Map<String, BrokerStatus> result = new TreeMap<>();
        health.forEach((id, entry) -> result.put(id, entry.status()));
        return Map.copyOf(result);
    }

    public synchronized BrokerHealth getHealth(String brokerId) {
        return health.get(brokerId);
    }

    public synchronized Map<String, BrokerHealth> getAllHealth() {
        return Map.copyOf(health);
    }

    public synchronized Set<String> aliveBrokers() {
        Set<String> alive = new TreeSet<>();
        health.forEach((id, entry) -> {
            if (entry.status() == BrokerStatus.ALIVE) {
                alive.add(id);
            }
        });
        return alive;
    }

    public synchronized boolean isAlive(String brokerId) {
        return getStatus(brokerId) == BrokerStatus.ALIVE;
    }

    public synchronized boolean containsBroker(String brokerId) {
        return brokers.containsKey(brokerId);
    }

    public synchronized void removeBroker(String brokerId) {
        brokers.remove(brokerId);
        health.remove(brokerId);
    }

    private void requireKnown(String brokerId) {
        if (!brokers.containsKey(brokerId)) {
            throw new IllegalArgumentException("Unknown broker: " + brokerId);
        }
    }

    private BrokerStatus statusOf(String brokerId) {
        BrokerHealth entry = health.get(brokerId);
        return entry == null ? BrokerStatus.UNKNOWN : entry.status();
    }

    private void notifyChange(String brokerId, BrokerStatus previous, BrokerStatus current) {
        if (previous == current) {
            return;
        }
        log.info("Broker {} status: {} -> {}", brokerId, previous, current);
        for (StatusListener listener : listeners) {
            try {
                listener.onStatusChange(brokerId, previous, current);
            } catch (RuntimeException e) {
                log.error("Broker status listener failed", e);
            }
        }
    }
}
