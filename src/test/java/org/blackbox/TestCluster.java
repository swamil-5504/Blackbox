package org.blackbox;

import org.blackbox.broker.Broker;
import org.blackbox.broker.BrokerConfig;
import org.blackbox.client.BlackboxClient;
import org.blackbox.cluster.ClusterConfig;
import org.blackbox.cluster.PartitionMetadata;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;

/** Runs real brokers in-process on free local ports, each with its own data directories. */
public final class TestCluster implements AutoCloseable {

    private final Path root;
    private final ClusterConfig clusterConfig;
    private final Map<String, Broker> running = new TreeMap<>();

    private TestCluster(Path root, ClusterConfig clusterConfig) {
        this.root = root;
        this.clusterConfig = clusterConfig;
    }

    public static TestCluster create(Path root, int brokers, Map<String, String> overrides) throws IOException {
        Properties properties = new Properties();
        properties.setProperty("cluster.name", "test-cluster");
        List<Integer> ports = freePorts(brokers * 3);
        for (int i = 1; i <= brokers; i++) {
            String id = "broker-" + i;
            properties.setProperty(id + ".host", "127.0.0.1");
            properties.setProperty(id + ".port", String.valueOf(ports.get((i - 1) * 3)));
            properties.setProperty(id + ".internal-port", String.valueOf(ports.get((i - 1) * 3 + 1)));
            properties.setProperty(id + ".http-port", String.valueOf(ports.get((i - 1) * 3 + 2)));
        }
        properties.setProperty("broker.heartbeat.interval.ms", "200");
        properties.setProperty("broker.session.timeout.ms", "1000");
        properties.setProperty("controller.interval.ms", "150");
        properties.setProperty("replica.lag.time.max.ms", "2500");
        properties.setProperty("replica.fetch.max.wait.ms", "200");
        properties.setProperty("consumer.session.timeout.ms", "2000");
        properties.setProperty("produce.timeout.ms", "4000");
        properties.setProperty("min.insync.replicas", String.valueOf(Math.min(2, brokers)));
        properties.setProperty("default.replication.factor", String.valueOf(Math.min(3, brokers)));
        overrides.forEach(properties::setProperty);
        return new TestCluster(root, ClusterConfig.fromProperties(properties));
    }

    public static TestCluster start(Path root, int brokers) throws Exception {
        return start(root, brokers, Map.of());
    }

    public static TestCluster start(Path root, int brokers, Map<String, String> overrides) throws Exception {
        TestCluster cluster = create(root, brokers, overrides);
        for (String id : cluster.clusterConfig.getBrokers().keySet()) {
            cluster.startBroker(id);
        }
        cluster.awaitHealthy();
        return cluster;
    }

    private static List<Integer> freePorts(int count) throws IOException {
        List<ServerSocket> sockets = new ArrayList<>();
        Set<Integer> ports = new HashSet<>();
        try {
            while (ports.size() < count) {
                ServerSocket socket = new ServerSocket(0);
                sockets.add(socket);
                ports.add(socket.getLocalPort());
            }
        } finally {
            for (ServerSocket socket : sockets) {
                socket.close();
            }
        }
        return new ArrayList<>(ports);
    }

    public BrokerConfig config(String id) {
        return BrokerConfig.from(id, clusterConfig, root.resolve("data").resolve(id), root.resolve("offsets").resolve(id));
    }

    public Broker startBroker(String id) throws IOException {
        Broker broker = new Broker(config(id)).start();
        running.put(id, broker);
        return broker;
    }

    public void stopBroker(String id) {
        Broker broker = running.remove(id);
        if (broker != null) {
            broker.close();
        }
    }

    public Broker broker(String id) {
        Broker broker = running.get(id);
        if (broker == null) {
            throw new IllegalStateException(id + " is not running");
        }
        return broker;
    }

    public Map<String, Broker> running() {
        return Map.copyOf(running);
    }

    public ClusterConfig clusterConfig() {
        return clusterConfig;
    }

    public Path root() {
        return root;
    }

    /** Waits until every running broker sees every other running broker and agrees on the controller. */
    public void awaitHealthy() {
        await("cluster healthy", () -> {
            Set<String> controllers = new HashSet<>();
            for (Broker broker : running.values()) {
                if (!broker.registry().aliveBrokers().containsAll(running.keySet())) {
                    return false;
                }
                controllers.add(broker.controller().currentControllerId());
            }
            if (controllers.size() != 1 || controllers.contains(null)) {
                return false;
            }
            String controller = controllers.iterator().next();
            return running.containsKey(controller) && running.get(controller).controller().isActive();
        }, 20_000);
    }

    public String controllerId() {
        for (Broker broker : running.values()) {
            if (broker.controller().isActive()) {
                return broker.brokerId();
            }
        }
        return null;
    }

    public PartitionMetadata partition(String topic, int partition) {
        return running.values().iterator().next().metadataManager().current().partition(topic, partition);
    }

    /** Waits until all running brokers have the same metadata version. */
    public void awaitMetadataConverged() {
        await("metadata converged", () -> running.values().stream()
                .map(b -> b.metadataManager().version()).distinct().count() == 1, 10_000);
    }

    public BlackboxClient client() {
        List<InetSocketAddress> bootstrap = new ArrayList<>();
        clusterConfig.getBrokers().values().forEach(a -> bootstrap.add(new InetSocketAddress(a.host(), a.port())));
        return new BlackboxClient(bootstrap, 15_000);
    }

    public BlackboxClient client(String brokerId) {
        ClusterConfig.BrokerAddress address = clusterConfig.getBroker(brokerId);
        return new BlackboxClient(List.of(new InetSocketAddress(address.host(), address.port())), 15_000);
    }

    public static void await(String description, BooleanSupplier condition, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            try {
                if (condition.getAsBoolean()) {
                    return;
                }
            } catch (RuntimeException ignored) {
                // condition not ready yet
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted waiting for " + description);
            }
        }
        throw new AssertionError("Timed out after " + timeoutMs + " ms waiting for " + description);
    }

    @Override
    public void close() {
        for (String id : List.copyOf(running.keySet())) {
            stopBroker(id);
        }
    }
}
