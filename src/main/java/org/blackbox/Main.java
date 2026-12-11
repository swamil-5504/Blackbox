package org.blackbox;

import org.blackbox.broker.Broker;
import org.blackbox.broker.BrokerConfig;
import org.blackbox.cluster.ClusterConfig;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

/**
 * Starts one broker.
 *
 * <pre>
 * Usage: Main [broker-id] [client-port] [data-directory] [offset-directory]
 * </pre>
 *
 * The cluster configuration is read from the classpath resource
 * {@code config/cluster.properties} unless {@code -Dblackbox.config=<file>}
 * points to a properties file on disk.
 */
public class Main {

    public static void main(String[] args) throws Exception {
        String brokerId = args.length > 0 ? args[0] : "broker-1";
        Integer port = args.length > 1 ? Integer.parseInt(args[1]) : null;
        Path dataDirectory = args.length > 2 ? Path.of(args[2]) : Path.of("data");
        Path offsetDirectory = args.length > 3 ? Path.of(args[3]) : Path.of("offsets");

        String configFile = System.getProperty("blackbox.config", System.getenv("BLACKBOX_CONFIG"));
        ClusterConfig clusterConfig = configFile == null || configFile.isBlank()
                ? ClusterConfig.load("config/cluster.properties")
                : ClusterConfig.loadFile(Path.of(configFile));

        ClusterConfig.BrokerAddress localBroker = clusterConfig.getBroker(brokerId);
        if (port != null && localBroker.port() != port) {
            throw new IllegalArgumentException(
                    "Configured port for " + brokerId + " is " + localBroker.port() + ", but startup port is " + port);
        }

        BrokerConfig config = BrokerConfig.from(brokerId, clusterConfig, dataDirectory, offsetDirectory);
        Broker broker = new Broker(config).start();

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            broker.close();
            stopped.countDown();
        }, "shutdown-" + brokerId));
        stopped.await();
    }
}
