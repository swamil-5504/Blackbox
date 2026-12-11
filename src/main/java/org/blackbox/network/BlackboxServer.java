package org.blackbox.network;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.blackbox.broker.BrokerConfig;
import org.blackbox.broker.TopicAdmin;
import org.blackbox.cluster.BrokerMetadata;
import org.blackbox.cluster.BrokerRegistry;
import org.blackbox.cluster.ClusterController;
import org.blackbox.cluster.ClusterMetadata;
import org.blackbox.cluster.MetadataManager;
import org.blackbox.cluster.PartitionMetadata;
import org.blackbox.cluster.TopicMetadata;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;
import org.blackbox.consumer.Consumer;
import org.blackbox.consumer.ConsumerGroupManager;
import org.blackbox.producer.Producer;
import org.blackbox.storage.LogRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Client-facing TCP server. Each line is one JSON request; each request gets
 * one JSON response line, except {@code PUBLISH} with {@code "acks": 0}, which
 * is fire-and-forget and gets no response. Errors are reported as
 * {@code {"status":"ERROR","errorCode":...,"message":...}}; retriable errors
 * set {@code "retriable": true} and {@code NOT_LEADER} errors include the
 * current leader's address.
 */
public class BlackboxServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(BlackboxServer.class);

    private final int port;
    private final BrokerConfig config;
    private final Producer producer;
    private final Consumer consumer;
    private final ConsumerGroupManager groupManager;
    private final MetadataManager metadataManager;
    private final BrokerRegistry registry;
    private final ClusterController controller;
    private final TopicAdmin topicAdmin;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Set<Socket> clients = ConcurrentHashMap.newKeySet();
    private ServerSocket serverSocket;
    private volatile boolean running;

    public BlackboxServer(
            int port,
            BrokerConfig config,
            Producer producer,
            Consumer consumer,
            ConsumerGroupManager groupManager,
            MetadataManager metadataManager,
            BrokerRegistry registry,
            ClusterController controller,
            TopicAdmin topicAdmin
    ) {
        this.port = port;
        this.config = config;
        this.producer = producer;
        this.consumer = consumer;
        this.groupManager = groupManager;
        this.metadataManager = metadataManager;
        this.registry = registry;
        this.controller = controller;
        this.topicAdmin = topicAdmin;
    }

    /** Binds the client port and accepts connections in the background. */
    public synchronized void start() throws IOException {
        serverSocket = new ServerSocket();
        serverSocket.setReuseAddress(true);
        serverSocket.bind(new InetSocketAddress(port));
        running = true;
        Thread.ofPlatform().name("client-acceptor-" + port).daemon(true).start(this::acceptLoop);
        log.info("BLACKBOX server listening on port {}", port);
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket socket = serverSocket.accept();
                clients.add(socket);
                Thread.ofVirtual().name("client-" + socket.getPort()).start(() -> handleClient(socket));
            } catch (IOException e) {
                if (running) {
                    log.error("Client accept failed: {}", e.getMessage());
                }
            }
        }
    }

    private void handleClient(Socket clientSocket) {
        log.debug("Client connected: {}", clientSocket.getRemoteSocketAddress());
        try (Socket socket = clientSocket;
             BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
             Writer writer = new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8)) {
            socket.setTcpNoDelay(true);
            String line;
            while (running && (line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                Map<String, Object> response;
                boolean silent = false;
                try {
                    JsonNode request = objectMapper.readTree(line);
                    silent = isFireAndForget(request);
                    response = processRequest(request);
                } catch (Exception e) {
                    response = errorResponse(e);
                    if (silent) {
                        log.warn("acks=0 publish failed: {}", response.get("message"));
                    }
                }
                if (!silent) {
                    writer.write(objectMapper.writeValueAsString(response));
                    writer.write('\n');
                    writer.flush();
                }
            }
        } catch (IOException e) {
            if (running) {
                log.debug("Client connection error: {}", e.getMessage());
            }
        } finally {
            clients.remove(clientSocket);
        }
    }

    private static boolean isFireAndForget(JsonNode request) {
        JsonNode acks = request.get("acks");
        return "PUBLISH".equalsIgnoreCase(request.path("command").asText())
                && acks != null && (acks.isInt() ? acks.intValue() == 0 : "0".equals(acks.asText()));
    }

    Map<String, Object> processRequest(JsonNode request) throws IOException {
        String command = requiredText(request, "command");
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", "OK");

        switch (command.toUpperCase()) {
            case "PUBLISH" -> {
                Producer.SendResult result = producer.send(new Producer.ProduceRequest(
                        requiredText(request, "topic"),
                        optionalInt(request, "partition"),
                        optionalString(request, "key"),
                        requiredString(request, "value"),
                        request.hasNonNull("timestamp") ? requiredLong(request, "timestamp") : null,
                        acks(request),
                        optionalString(request, "producerId"),
                        request.hasNonNull("sequence") ? requiredLong(request, "sequence") : LogRecord.NO_SEQUENCE,
                        optionalString(request, "partitioner")));
                response.put("topic", result.topic());
                response.put("partition", result.partition());
                response.put("offset", result.offset());
                response.put("duplicate", result.duplicate());
                response.put("leader", result.leader());
            }
            case "FETCH" -> {
                Consumer.FetchResult result = consumer.fetch(
                        requiredText(request, "topic"),
                        requiredInt(request, "partition"),
                        requiredLong(request, "offset"),
                        requiredInt(request, "limit"));
                putFetch(response, result);
            }
            case "FETCH_GROUP" -> {
                String groupId = requiredText(request, "groupId");
                String consumerId = requiredText(request, "consumerId");
                String topic = requiredText(request, "topic");
                int partition = requiredInt(request, "partition");
                groupManager.validateOwnership(groupId, consumerId, topic, partition);
                Consumer.FetchResult result = consumer.pollGroup(groupId, topic, partition, requiredInt(request, "limit"));
                response.put("groupId", groupId);
                response.put("consumerId", consumerId);
                response.put("generation", groupManager.getGroup(groupId).getGeneration());
                putFetch(response, result);
            }
            case "COMMIT_OFFSET" -> {
                String groupId = requiredText(request, "groupId");
                String topic = requiredText(request, "topic");
                int partition = requiredInt(request, "partition");
                long offset = requiredLong(request, "offset");
                groupManager.getGroup(groupId);
                if (request.hasNonNull("consumerId")) {
                    groupManager.validateOwnership(groupId, requiredText(request, "consumerId"), topic, partition);
                }
                consumer.commitGroupOffset(groupId, topic, partition, offset);
                response.put("message", "Offset committed successfully");
                response.put("groupId", groupId);
                response.put("topic", topic);
                response.put("partition", partition);
                response.put("offset", offset);
            }
            case "CREATE_TOPIC" -> {
                String topic = requiredText(request, "topic");
                int partitions = requiredInt(request, "partitions");
                TopicMetadata created = topicAdmin.createTopic(topic, partitions, optionalInt(request, "replicationFactor"));
                response.put("message", "Topic created successfully");
                response.put("topic", topic);
                response.put("partitions", partitions);
                response.put("replicationFactor", created.replicationFactor());
            }
            case "DELETE_TOPIC" -> {
                String topic = requiredText(request, "topic");
                topicAdmin.deleteTopic(topic);
                response.put("message", "Topic deleted");
                response.put("topic", topic);
            }
            case "LIST_TOPICS" -> response.put("topics", List.copyOf(metadataManager.current().topics().keySet()));
            case "METADATA" -> putMetadata(response);
            case "CREATE_GROUP" -> {
                String groupId = requiredText(request, "groupId");
                groupManager.createGroup(groupId);
                response.put("message", "Consumer group created successfully");
                response.put("groupId", groupId);
            }
            case "JOIN_GROUP" -> {
                String groupId = requiredText(request, "groupId");
                String consumerId = requiredText(request, "consumerId");
                int generation = groupManager.registerConsumer(groupId, consumerId);
                response.put("message", "Consumer joined group successfully");
                response.put("groupId", groupId);
                response.put("consumerId", consumerId);
                response.put("generation", generation);
                response.put("sessionTimeoutMs", groupManager.sessionTimeoutMs());
            }
            case "LEAVE_GROUP" -> {
                String groupId = requiredText(request, "groupId");
                String consumerId = requiredText(request, "consumerId");
                groupManager.removeConsumer(groupId, consumerId);
                response.put("message", "Consumer left group successfully");
                response.put("groupId", groupId);
                response.put("consumerId", consumerId);
            }
            case "HEARTBEAT" -> {
                ConsumerGroupManager.HeartbeatResult result = groupManager.heartbeat(
                        requiredText(request, "groupId"), requiredText(request, "consumerId"));
                response.put("groupId", result.groupId());
                response.put("consumerId", result.consumerId());
                response.put("generation", result.generation());
            }
            case "SUBSCRIBE" -> {
                String groupId = requiredText(request, "groupId");
                String topic = requiredText(request, "topic");
                groupManager.subscribeTopic(groupId, topic);
                response.put("message", "Topic subscription successful");
                response.put("groupId", groupId);
                response.put("topic", topic);
                response.put("partitions", metadataManager.partitionCount(topic));
            }
            case "GET_ASSIGNMENTS" -> {
                String groupId = requiredText(request, "groupId");
                String consumerId = requiredText(request, "consumerId");
                String topic = requiredText(request, "topic");
                List<Integer> partitions = groupManager.assignedPartitions(groupId, consumerId, topic);
                response.put("groupId", groupId);
                response.put("consumerId", consumerId);
                response.put("topic", topic);
                response.put("partitions", partitions);
                response.put("generation", groupManager.getGroup(groupId).getGeneration());
            }
            default -> throw new IllegalArgumentException("Unknown command: " + command);
        }
        return response;
    }

    private void putFetch(Map<String, Object> response, Consumer.FetchResult result) {
        response.put("topic", result.topic());
        response.put("partition", result.partition());
        response.put("messages", result.messages());
        response.put("highWatermark", result.highWatermark());
        response.put("logStartOffset", result.logStartOffset());
        response.put("nextOffset", result.nextOffset());
    }

    private void putMetadata(Map<String, Object> response) {
        ClusterMetadata metadata = metadataManager.current();
        List<Map<String, Object>> brokers = new ArrayList<>();
        registry.getAllBrokers().forEach((id, broker) -> {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("brokerId", id);
            entry.put("host", broker.host());
            entry.put("port", broker.clientPort());
            entry.put("status", registry.getStatus(id));
            brokers.add(entry);
        });
        List<Map<String, Object>> topics = new ArrayList<>();
        for (TopicMetadata topic : metadata.topics().values()) {
            List<Map<String, Object>> partitions = new ArrayList<>();
            for (PartitionMetadata partition : topic.partitions()) {
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("partition", partition.partition());
                entry.put("leader", partition.leader());
                entry.put("leaderEpoch", partition.leaderEpoch());
                entry.put("replicas", partition.replicas());
                entry.put("isr", partition.isr());
                partitions.add(entry);
            }
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("topic", topic.name());
            entry.put("replicationFactor", topic.replicationFactor());
            entry.put("partitions", partitions);
            topics.add(entry);
        }
        response.put("metadataVersion", metadata.version());
        response.put("controller", controller.currentControllerId());
        response.put("brokers", brokers);
        response.put("topics", topics);
    }

    private Map<String, Object> errorResponse(Exception e) {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("status", "ERROR");
        ErrorCode code;
        if (e instanceof BrokerException broker) {
            code = broker.code();
            Object leader = broker.details().get("leader");
            if (leader instanceof String leaderId) {
                error.put("leader", leaderId);
                BrokerMetadata metadata = registry.getBroker(leaderId);
                if (metadata != null) {
                    error.put("leaderHost", metadata.host());
                    error.put("leaderPort", metadata.clientPort());
                }
            }
        } else if (e instanceof ConsumerGroupManager.UnknownMemberException) {
            code = ErrorCode.UNKNOWN_MEMBER;
        } else if (e instanceof IllegalArgumentException || e instanceof IllegalStateException
                || e instanceof com.fasterxml.jackson.core.JsonProcessingException) {
            code = ErrorCode.INVALID_REQUEST;
        } else {
            code = ErrorCode.INTERNAL_ERROR;
            log.error("Client request failed", e);
        }
        error.put("errorCode", code.name());
        error.put("retriable", code.retriable());
        error.put("message", e.getMessage() == null ? "Request failed" : e.getMessage());
        return error;
    }

    private int acks(JsonNode request) {
        JsonNode acks = request.get("acks");
        if (acks == null || acks.isNull()) {
            return config.defaultAcks();
        }
        return BrokerConfig.parseAcks(acks.asText());
    }

    private static String requiredText(JsonNode request, String field) {
        JsonNode value = request.get(field);
        if (value == null || !value.isTextual() || value.asText().isBlank()) {
            throw new IllegalArgumentException("Missing or invalid field: " + field);
        }
        return value.asText();
    }

    /** A string that may be empty. */
    private static String requiredString(JsonNode request, String field) {
        JsonNode value = request.get(field);
        if (value == null || !value.isTextual()) {
            throw new IllegalArgumentException("Missing or invalid field: " + field);
        }
        return value.asText();
    }

    private static String optionalString(JsonNode request, String field) {
        JsonNode value = request.get(field);
        if (value == null || value.isNull()) {
            return null;
        }
        if (!value.isTextual()) {
            throw new IllegalArgumentException("'" + field + "' must be a string or null");
        }
        return value.asText();
    }

    private static Integer optionalInt(JsonNode request, String field) {
        return request.hasNonNull(field) ? requiredInt(request, field) : null;
    }

    private static int requiredInt(JsonNode request, String field) {
        JsonNode value = request.get(field);
        if (value == null || !value.isIntegralNumber() || !value.canConvertToInt()) {
            throw new IllegalArgumentException("Missing or invalid integer field: " + field);
        }
        return value.intValue();
    }

    private static long requiredLong(JsonNode request, String field) {
        JsonNode value = request.get(field);
        if (value == null || !value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new IllegalArgumentException("Missing or invalid long field: " + field);
        }
        return value.longValue();
    }

    @Override
    public synchronized void close() {
        running = false;
        try {
            if (serverSocket != null) {
                serverSocket.close();
            }
        } catch (IOException e) {
            log.debug("Error closing client server: {}", e.getMessage());
        }
        for (Socket socket : clients) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // closing anyway
            }
        }
        clients.clear();
    }
}
