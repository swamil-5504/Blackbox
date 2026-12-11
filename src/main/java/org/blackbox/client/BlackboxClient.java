package org.blackbox.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Java client for the BLACKBOX TCP protocol. It discovers the cluster from a
 * list of bootstrap brokers, caches partition leadership, and talks to
 * partition leaders directly. Connections are reused per broker.
 */
public class BlackboxClient implements AutoCloseable {

    public record PartitionInfo(int partition, String leader, List<String> replicas, List<String> isr) {
    }

    public record BrokerAddress(String brokerId, String host, int port) {
    }

    private final List<InetSocketAddress> bootstrap;
    private final int requestTimeoutMs;
    private final ObjectMapper json = new ObjectMapper();
    private final Map<String, Connection> connections = new ConcurrentHashMap<>();
    private volatile Map<String, BrokerAddress> brokers = Map.of();
    private volatile Map<String, List<PartitionInfo>> topics = Map.of();

    public BlackboxClient(List<InetSocketAddress> bootstrap, int requestTimeoutMs) {
        if (bootstrap.isEmpty()) {
            throw new IllegalArgumentException("At least one bootstrap broker is required");
        }
        this.bootstrap = List.copyOf(bootstrap);
        this.requestTimeoutMs = requestTimeoutMs;
    }

    public static BlackboxClient connect(String host, int port) {
        return new BlackboxClient(List.of(new InetSocketAddress(host, port)), 15_000);
    }

    public ObjectMapper json() {
        return json;
    }

    public ObjectNode request(String command) {
        return json.createObjectNode().put("command", command);
    }

    // ------------------------------------------------------------------ metadata

    /** Refreshes broker addresses and partition leadership from any reachable broker. */
    public synchronized void refreshMetadata() throws IOException {
        IOException last = null;
        List<InetSocketAddress> candidates = new ArrayList<>();
        brokers.values().forEach(b -> candidates.add(new InetSocketAddress(b.host(), b.port())));
        candidates.addAll(bootstrap);
        for (InetSocketAddress address : candidates) {
            try {
                JsonNode response = sendTo(address, request("METADATA"));
                Map<String, BrokerAddress> newBrokers = new HashMap<>();
                for (JsonNode broker : response.path("brokers")) {
                    newBrokers.put(broker.path("brokerId").asText(), new BrokerAddress(
                            broker.path("brokerId").asText(), broker.path("host").asText(), broker.path("port").asInt()));
                }
                Map<String, List<PartitionInfo>> newTopics = new HashMap<>();
                for (JsonNode topic : response.path("topics")) {
                    List<PartitionInfo> partitions = new ArrayList<>();
                    for (JsonNode partition : topic.path("partitions")) {
                        partitions.add(new PartitionInfo(
                                partition.path("partition").asInt(),
                                partition.path("leader").isNull() ? null : partition.path("leader").asText(),
                                strings(partition.path("replicas")),
                                strings(partition.path("isr"))));
                    }
                    newTopics.put(topic.path("topic").asText(), List.copyOf(partitions));
                }
                brokers = Map.copyOf(newBrokers);
                topics = Map.copyOf(newTopics);
                return;
            } catch (IOException e) {
                last = e;
            } catch (BrokerException e) {
                last = new IOException(e.getMessage(), e);
            }
        }
        throw last != null ? last : new IOException("No broker reachable");
    }

    public List<PartitionInfo> partitions(String topic) throws IOException {
        List<PartitionInfo> partitions = topics.get(topic);
        if (partitions == null) {
            refreshMetadata();
            partitions = topics.get(topic);
        }
        if (partitions == null) {
            throw new BrokerException(ErrorCode.UNKNOWN_TOPIC, "Topic does not exist: " + topic);
        }
        return partitions;
    }

    // ------------------------------------------------------------------ requests

    /** Sends a request to the given broker (or any bootstrap broker if null). */
    public JsonNode send(String brokerId, ObjectNode request) throws IOException {
        InetSocketAddress address = bootstrap.getFirst();
        if (brokerId != null) {
            BrokerAddress broker = brokers.get(brokerId);
            if (broker == null) {
                refreshMetadata();
                broker = brokers.get(brokerId);
            }
            if (broker == null) {
                throw new IOException("Unknown broker " + brokerId);
            }
            address = new InetSocketAddress(broker.host(), broker.port());
        }
        return sendTo(address, request);
    }

    /** Sends a request to the leader of a partition. */
    public JsonNode sendToLeader(String topic, int partition, ObjectNode request) throws IOException {
        List<PartitionInfo> partitions = partitions(topic);
        if (partition < 0 || partition >= partitions.size()) {
            throw new BrokerException(ErrorCode.UNKNOWN_PARTITION, "Invalid partition number: " + partition);
        }
        String leader = partitions.get(partition).leader();
        if (leader == null) {
            throw new BrokerException(ErrorCode.LEADER_NOT_AVAILABLE, topic + "-" + partition + " has no leader");
        }
        return send(leader, request);
    }

    /** Sends a request whose response is not awaited ({@code acks=0}). */
    public void sendNoResponse(String brokerId, ObjectNode request) throws IOException {
        BrokerAddress broker = brokers.get(brokerId);
        if (broker == null) {
            throw new IOException("Unknown broker " + brokerId);
        }
        InetSocketAddress address = new InetSocketAddress(broker.host(), broker.port());
        Connection connection = connection(address);
        try {
            connection.writeOnly(json.writeValueAsString(request));
        } catch (IOException e) {
            connections.remove(key(address), connection);
            connection.close();
            throw e;
        }
    }

    private JsonNode sendTo(InetSocketAddress address, ObjectNode request) throws IOException {
        Connection connection = connection(address);
        String line;
        try {
            line = connection.exchange(json.writeValueAsString(request), requestTimeoutMs);
        } catch (IOException e) {
            connections.remove(key(address), connection);
            connection.close();
            throw e;
        }
        JsonNode response = json.readTree(line);
        if ("ERROR".equals(response.path("status").asText())) {
            ErrorCode code;
            try {
                code = ErrorCode.valueOf(response.path("errorCode").asText("INTERNAL_ERROR"));
            } catch (IllegalArgumentException e) {
                code = ErrorCode.INTERNAL_ERROR;
            }
            Map<String, Object> details = new HashMap<>();
            if (response.hasNonNull("leader")) {
                details.put("leader", response.get("leader").asText());
            }
            throw new BrokerException(code, response.path("message").asText(), details);
        }
        return response;
    }

    private Connection connection(InetSocketAddress address) throws IOException {
        String key = key(address);
        Connection existing = connections.get(key);
        if (existing != null && existing.isOpen()) {
            return existing;
        }
        Connection created = new Connection(address);
        Connection raced = connections.putIfAbsent(key, created);
        if (raced != null && raced.isOpen()) {
            created.close();
            return raced;
        }
        connections.put(key, created);
        return created;
    }

    private static String key(InetSocketAddress address) {
        return address.getHostString() + ":" + address.getPort();
    }

    private static List<String> strings(JsonNode array) {
        List<String> values = new ArrayList<>();
        array.forEach(node -> values.add(node.asText()));
        return List.copyOf(values);
    }

    @Override
    public void close() {
        connections.values().forEach(Connection::close);
        connections.clear();
    }

    private static final class Connection {
        private final Socket socket;
        private final BufferedReader reader;
        private final Writer writer;

        Connection(InetSocketAddress address) throws IOException {
            socket = new Socket();
            socket.connect(address, 3_000);
            socket.setTcpNoDelay(true);
            reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            writer = new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8);
        }

        synchronized String exchange(String request, int timeoutMs) throws IOException {
            socket.setSoTimeout(timeoutMs);
            writer.write(request);
            writer.write('\n');
            writer.flush();
            String line = reader.readLine();
            if (line == null) {
                throw new IOException("Connection closed by broker");
            }
            return line;
        }

        synchronized void writeOnly(String request) throws IOException {
            writer.write(request);
            writer.write('\n');
            writer.flush();
        }

        boolean isOpen() {
            return !socket.isClosed();
        }

        void close() {
            try {
                socket.close();
            } catch (IOException ignored) {
                // closing anyway
            }
        }
    }
}
