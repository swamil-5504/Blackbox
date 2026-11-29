
package org.blackbox.cluster;

public record BrokerMetadata(
        String brokerId,
        String clusterName,
        String host,
        int clientPort,
        int internalPort
) {

    public BrokerMetadata {
        if (brokerId == null || brokerId.isBlank()) {
            throw new IllegalArgumentException(
                    "Broker ID cannot be empty"
            );
        }

        if (clusterName == null || clusterName.isBlank()) {
            throw new IllegalArgumentException(
                    "Cluster name cannot be empty"
            );
        }

        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException(
                    "Broker host cannot be empty"
            );
        }

        if (clientPort < 1 || clientPort > 65535) {
            throw new IllegalArgumentException(
                    "Invalid client port: " + clientPort
            );
        }

        if (internalPort < 1 || internalPort > 65535) {
            throw new IllegalArgumentException(
                    "Invalid internal port: " + internalPort
            );
        }
    }
}
