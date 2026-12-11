package org.blackbox.cluster;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

/**
 * Static cluster membership and shared settings, loaded from a properties
 * file. Each broker is declared with {@code <id>.host}, {@code <id>.port},
 * {@code <id>.internal-port} and optionally {@code <id>.http-port}.
 */
public class ClusterConfig {

    private final String clusterName;
    private final Map<String, BrokerAddress> brokers;
    private final Properties properties;

    private ClusterConfig(String clusterName, Map<String, BrokerAddress> brokers, Properties properties) {
        this.clusterName = clusterName;
        this.brokers = Map.copyOf(brokers);
        this.properties = properties;
    }

    /** Loads a classpath resource, e.g. {@code config/cluster.properties}. */
    public static ClusterConfig load(String resourcePath) throws IOException {
        Properties properties = new Properties();
        try (InputStream input = ClusterConfig.class.getClassLoader().getResourceAsStream(resourcePath)) {
            if (input == null) {
                throw new IOException("Config file not found: " + resourcePath);
            }
            properties.load(input);
        }
        return fromProperties(properties);
    }

    /** Loads a properties file from disk. */
    public static ClusterConfig loadFile(Path file) throws IOException {
        Properties properties = new Properties();
        try (InputStream input = Files.newInputStream(file)) {
            properties.load(input);
        }
        return fromProperties(properties);
    }

    public static ClusterConfig fromProperties(Properties source) {
        Properties properties = new Properties();
        properties.putAll(source);

        String clusterName = properties.getProperty("cluster.name");
        if (clusterName == null || clusterName.isBlank()) {
            throw new IllegalArgumentException("Missing cluster.name");
        }

        Map<String, BrokerAddress> brokers = new TreeMap<>();
        for (String key : properties.stringPropertyNames()) {
            if (!key.endsWith(".host")) {
                continue;
            }
            String brokerId = key.substring(0, key.length() - ".host".length());
            String host = properties.getProperty(key);
            String portValue = properties.getProperty(brokerId + ".port");
            String internalPortValue = properties.getProperty(brokerId + ".internal-port");
            String httpPortValue = properties.getProperty(brokerId + ".http-port", "0");

            if (host == null || host.isBlank() || portValue == null || internalPortValue == null) {
                throw new IllegalArgumentException("Invalid configuration for " + brokerId);
            }
            int port;
            int internalPort;
            int httpPort;
            try {
                port = Integer.parseInt(portValue.trim());
                internalPort = Integer.parseInt(internalPortValue.trim());
                httpPort = Integer.parseInt(httpPortValue.trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid port configuration for " + brokerId, e);
            }
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("Port out of range for " + brokerId);
            }
            if (internalPort < 1 || internalPort > 65535) {
                throw new IllegalArgumentException("Internal port out of range for " + brokerId);
            }
            if (httpPort < 0 || httpPort > 65535) {
                throw new IllegalArgumentException("HTTP port out of range for " + brokerId);
            }
            if (port == internalPort || port == httpPort || internalPort == httpPort) {
                throw new IllegalArgumentException("Client, internal and HTTP ports must be different for " + brokerId);
            }
            brokers.put(brokerId, new BrokerAddress(host.trim(), port, internalPort, httpPort));
        }

        if (brokers.isEmpty()) {
            throw new IllegalArgumentException("No brokers found in cluster configuration");
        }
        return new ClusterConfig(clusterName.trim(), brokers, properties);
    }

    public String getClusterName() {
        return clusterName;
    }

    public Map<String, BrokerAddress> getBrokers() {
        return brokers;
    }

    public BrokerAddress getBroker(String brokerId) {
        BrokerAddress address = brokers.get(brokerId);
        if (address == null) {
            throw new IllegalArgumentException("Unknown broker: " + brokerId);
        }
        return address;
    }

    /** Number of brokers that constitutes a strict majority of the configured cluster. */
    public int quorumSize() {
        return brokers.size() / 2 + 1;
    }

    /** A setting from the file, overridable with the system property {@code blackbox.<key>}. */
    public String setting(String key, String defaultValue) {
        String override = System.getProperty("blackbox." + key);
        if (override != null) {
            return override.trim();
        }
        String value = properties.getProperty(key);
        return value == null ? defaultValue : value.trim();
    }

    public record BrokerAddress(String host, int port, int internalPort, int httpPort) {

        public BrokerAddress(String host, int port, int internalPort) {
            this(host, port, internalPort, 0);
        }
    }
}
