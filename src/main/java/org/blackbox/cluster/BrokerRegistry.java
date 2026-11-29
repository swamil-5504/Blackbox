
package org.blackbox.cluster;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class BrokerRegistry {

    public enum BrokerStatus {
        ALIVE,
        UNAVAILABLE
    }

    private final Map<String, BrokerMetadata> brokers =
            new ConcurrentHashMap<>();

    private final Map<String, BrokerStatus> statuses =
            new ConcurrentHashMap<>();

    public void register(BrokerMetadata metadata) {

        if (metadata == null) {
            throw new IllegalArgumentException(
                    "Broker metadata cannot be null"
            );
        }

        brokers.put(metadata.brokerId(), metadata);
        statuses.put(metadata.brokerId(), BrokerStatus.ALIVE);

        System.out.println(
                "Registered broker: " + metadata.brokerId()
        );
    }

    public void updateMetadata(BrokerMetadata metadata) {

        if (metadata == null) {
            throw new IllegalArgumentException(
                    "Broker metadata cannot be null"
            );
        }

        brokers.put(metadata.brokerId(), metadata);

        statuses.putIfAbsent(
                metadata.brokerId(),
                BrokerStatus.UNAVAILABLE
        );

        System.out.println(
                "Updated metadata for broker: " + metadata.brokerId()
        );
    }

    public void mergeMetadata(
            Iterable<BrokerMetadata> receivedMetadata
    ) {

        for (BrokerMetadata metadata : receivedMetadata) {
            updateMetadata(metadata);
        }
    }

    public BrokerMetadata getBroker(String brokerId) {
        return brokers.get(brokerId);
    }

    public Map<String, BrokerMetadata> getAllBrokers() {
        return Map.copyOf(brokers);
    }

    public BrokerStatus getStatus(String brokerId) {
        return statuses.get(brokerId);
    }

    public void updateStatus(
            String brokerId,
            BrokerStatus status
    ) {
        if (!brokers.containsKey(brokerId)) {
            throw new IllegalArgumentException(
                    "Unknown broker: " + brokerId
            );
        }

        statuses.put(brokerId, status);

        System.out.println(
                "Broker " + brokerId + " status: " + status
        );
    }

    public Map<String, BrokerStatus> getAllStatuses() {
        return Map.copyOf(statuses);
    }

    public boolean containsBroker(String brokerId) {
        return brokers.containsKey(brokerId);
    }

    public void removeBroker(String brokerId) {
        brokers.remove(brokerId);
        statuses.remove(brokerId);
    }
}
