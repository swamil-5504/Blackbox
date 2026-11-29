
package org.blackbox.cluster;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class HeartbeatMonitor implements AutoCloseable {

    private final String localBrokerId;
    private final InterBrokerClient client;
    private final BrokerRegistry registry;
    private final ClusterConfig clusterConfig;

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor();

    public HeartbeatMonitor(
            String localBrokerId,
            InterBrokerClient client,
            BrokerRegistry registry,
            ClusterConfig clusterConfig
    ) {
        this.localBrokerId = localBrokerId;
        this.client = client;
        this.registry = registry;
        this.clusterConfig = clusterConfig;
    }

    public void start() {

        scheduler.scheduleAtFixedRate(
                this::checkBrokers,
                5,
                5,
                TimeUnit.SECONDS
        );

        System.out.println("Heartbeat monitor started.");
    }

    private void checkBrokers() {

        clusterConfig.getBrokers().forEach((brokerId, metadata) -> {

            if (brokerId.equals(localBrokerId)) {
                return;
            }

            try {
                client.ping(brokerId);

                registry.updateStatus(
                        brokerId,
                        BrokerRegistry.BrokerStatus.ALIVE
                );

                synchronizeMetadata(brokerId);

            } catch (Exception pingException) {

                System.out.println(
                        "Broker " + brokerId
                                + " is not responding. Attempting reconnection..."
                );

                try {
                    BrokerMetadata recoveredMetadata =
                            client.reconnect(
                                    brokerId,
                                    metadata.host(),
                                    metadata.internalPort()
                            );

                    registry.register(recoveredMetadata);

                    System.out.println(
                            "Broker " + brokerId
                                    + " recovered successfully."
                    );

                    synchronizeMetadata(brokerId);

                } catch (Exception reconnectException) {

                    if (registry.containsBroker(brokerId)) {
                        registry.updateStatus(
                                brokerId,
                                BrokerRegistry.BrokerStatus.UNAVAILABLE
                        );
                    }

                    System.err.println(
                            "Reconnection to " + brokerId
                                    + " failed: "
                                    + reconnectException.getMessage()
                    );
                }
            }
        });
    }

    private void synchronizeMetadata(String remoteBrokerId) {

        try {
            var receivedMetadata =
                    client.getClusterMetadata(remoteBrokerId);

            registry.mergeMetadata(receivedMetadata);

            System.out.println(
                    "Synchronized cluster metadata from "
                            + remoteBrokerId
                            + ". Received "
                            + receivedMetadata.size()
                            + " broker entries."
            );

        } catch (Exception e) {

            System.err.println(
                    "Metadata synchronization with "
                            + remoteBrokerId
                            + " failed: " + e.getMessage()
            );
        }
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}
