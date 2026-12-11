package org.blackbox.cluster;

/** Identity and network endpoints of a broker. {@code httpPort} is 0 when the management API is disabled. */
public record BrokerMetadata(
        String brokerId,
        String clusterName,
        String host,
        int clientPort,
        int internalPort,
        int httpPort
) {

    public BrokerMetadata {
        if (brokerId == null || brokerId.isBlank()) {
            throw new IllegalArgumentException("Broker ID cannot be empty");
        }
        if (clusterName == null || clusterName.isBlank()) {
            throw new IllegalArgumentException("Cluster name cannot be empty");
        }
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("Broker host cannot be empty");
        }
        if (clientPort < 1 || clientPort > 65535) {
            throw new IllegalArgumentException("Invalid client port: " + clientPort);
        }
        if (internalPort < 1 || internalPort > 65535) {
            throw new IllegalArgumentException("Invalid internal port: " + internalPort);
        }
        if (httpPort < 0 || httpPort > 65535) {
            throw new IllegalArgumentException("Invalid HTTP port: " + httpPort);
        }
    }

    public BrokerMetadata(String brokerId, String clusterName, String host, int clientPort, int internalPort) {
        this(brokerId, clusterName, host, clientPort, internalPort, 0);
    }
}
