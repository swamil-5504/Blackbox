package org.blackbox.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.blackbox.broker.Broker;
import org.blackbox.cluster.BrokerMetadata;
import org.blackbox.cluster.BrokerRegistry;
import org.blackbox.cluster.ClusterMetadata;
import org.blackbox.cluster.PartitionMetadata;
import org.blackbox.cluster.TopicMetadata;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;
import org.blackbox.consumer.Consumer;
import org.blackbox.consumer.ConsumerGroupManager;
import org.blackbox.metrics.BrokerStats;
import org.blackbox.producer.Producer;
import org.blackbox.replication.ReplicaManager;
import org.blackbox.storage.LogRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Read-mostly JSON management API over HTTP, enabled when a broker has an
 * {@code http-port}. Every broker serves the whole API; cluster-wide views
 * are assembled by asking peers for their {@code BROKER_STATUS}.
 *
 * <pre>
 * GET    /api/health                                   liveness and controller
 * GET    /api/config                                   effective broker settings
 * GET    /api/cluster                                  brokers, health, controller, topics
 * GET    /api/status                                   this broker's status report
 * GET    /api/cluster/status                           status reports of every broker
 * GET    /api/metrics?seconds=60                       counters and per-second history
 * GET    /api/events?limit=100                         recent events of this broker
 * GET    /api/groups                                   consumer groups coordinated here
 * GET    /api/topics                                   all topics with partition metadata
 * POST   /api/topics                                   {"name","partitions","replicationFactor"?}
 * GET    /api/topics/{topic}                           one topic with partition offsets
 * DELETE /api/topics/{topic}
 * POST   /api/topics/{topic}/messages                  {"value","key"?,"partition"?,"acks"?}
 * GET    /api/topics/{topic}/partitions/{p}/messages?offset=0&amp;limit=100
 * </pre>
 *
 * Errors use the same body as the TCP protocol:
 * {@code {"status":"ERROR","errorCode":...,"retriable":...,"message":...}}.
 */
public final class ManagementHttpServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ManagementHttpServer.class);
    private static final int MAX_BODY_BYTES = 4 * 1024 * 1024;
    private static final int PEER_STATUS_TIMEOUT_MS = 2_000;

    private final Broker broker;
    private final int port;
    private final String corsOrigin;
    private final ObjectMapper json = new ObjectMapper();
    private HttpServer server;
    private ExecutorService executor;

    public ManagementHttpServer(Broker broker, int port) {
        this.broker = broker;
        this.port = port;
        this.corsOrigin = broker.config().httpCorsOrigin();
    }

    public synchronized void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress(port), 0);
        executor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(executor);
        server.createContext("/", this::handle);
        server.start();
        log.info("Management HTTP API listening on port {}", port);
    }

    public int port() {
        return server == null ? port : server.getAddress().getPort();
    }

    // ------------------------------------------------------------------ dispatch

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (corsOrigin != null && !corsOrigin.isBlank()) {
                exchange.getResponseHeaders().set("Access-Control-Allow-Origin", corsOrigin);
            }
            String method = exchange.getRequestMethod().toUpperCase();
            if (method.equals("OPTIONS")) {
                exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS");
                exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
                exchange.sendResponseHeaders(204, -1);
                return;
            }
            String rawPath = exchange.getRequestURI().getRawPath();
            if (!rawPath.equals("/api") && !rawPath.startsWith("/api/")) {
                serveStatic(exchange, method, rawPath);
                return;
            }
            int status = 200;
            Object body;
            try {
                Response response = route(method, segments(exchange.getRequestURI().getRawPath()), exchange);
                status = response.status();
                body = response.body();
            } catch (HttpError e) {
                status = e.status;
                body = error(e.code, e.getMessage());
            } catch (Exception e) {
                ErrorCode code = errorCode(e);
                status = httpStatus(code);
                if (code == ErrorCode.INTERNAL_ERROR) {
                    log.error("HTTP {} {} failed", method, exchange.getRequestURI(), e);
                }
                Map<String, Object> failure = error(code, e.getMessage() == null ? "Request failed" : e.getMessage());
                if (e instanceof BrokerException be && be.details().get("leader") instanceof String leader) {
                    failure.put("leader", leader);
                }
                body = failure;
            }
            byte[] bytes = json.writeValueAsBytes(body);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }
    }

    /** Serves the dashboard from the classpath folder {@code web/}; {@code /} maps to {@code index.html}. */
    private void serveStatic(HttpExchange exchange, String method, String rawPath) throws IOException {
        if (!method.equals("GET") && !method.equals("HEAD")) {
            exchange.sendResponseHeaders(405, -1);
            return;
        }
        String path = rawPath.equals("/") ? "/index.html" : rawPath;
        byte[] bytes = null;
        // Segments may not start with '.', so "..", hidden files and encoded tricks never match.
        if (path.matches("(/[A-Za-z0-9_-][A-Za-z0-9_.-]*)+\\.(html|js|css|svg)")) {
            try (InputStream in = ManagementHttpServer.class.getResourceAsStream("/web" + path)) {
                if (in != null) {
                    bytes = in.readAllBytes();
                }
            }
        }
        if (bytes == null) {
            byte[] notFound = "Not found".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
            exchange.sendResponseHeaders(404, notFound.length);
            exchange.getResponseBody().write(notFound);
            return;
        }
        String type = switch (path.substring(path.lastIndexOf('.') + 1)) {
            case "html" -> "text/html; charset=utf-8";
            case "js" -> "text/javascript; charset=utf-8";
            case "css" -> "text/css; charset=utf-8";
            default -> "image/svg+xml";
        };
        exchange.getResponseHeaders().set("Content-Type", type);
        exchange.getResponseHeaders().set("Cache-Control", "no-cache");
        if (method.equals("HEAD")) {
            exchange.sendResponseHeaders(200, -1);
            return;
        }
        exchange.sendResponseHeaders(200, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private record Response(int status, Object body) {
        static Response ok(Object body) {
            return new Response(200, body);
        }
    }

    private Response route(String method, List<String> path, HttpExchange exchange) throws Exception {
        if (path.isEmpty() || !path.getFirst().equals("api")) {
            throw new HttpError(404, ErrorCode.INVALID_REQUEST, "Not found; the API lives under /api");
        }
        List<String> p = path.subList(1, path.size());
        Map<String, String> query = query(exchange.getRequestURI().getRawQuery());

        if (p.size() == 1) {
            switch (p.getFirst()) {
                case "health" -> { return get(method, this::health); }
                case "config" -> { return get(method, this::config); }
                case "cluster" -> { return get(method, this::cluster); }
                case "status" -> { return get(method, broker::statusReport); }
                case "metrics" -> { return get(method, () -> metrics(intParam(query, "seconds", 60))); }
                case "events" -> { return get(method, () -> broker.events().recent(intParam(query, "limit", 100))); }
                case "groups" -> { return get(method, () -> broker.groupManager().snapshots()); }
                case "topics" -> {
                    if (method.equals("GET")) {
                        return Response.ok(topics());
                    }
                    if (method.equals("POST")) {
                        return createTopic(readBody(exchange));
                    }
                    throw methodNotAllowed();
                }
                default -> { }
            }
        }
        if (p.size() == 2 && p.get(0).equals("cluster") && p.get(1).equals("status")) {
            return get(method, this::clusterStatus);
        }
        if (p.size() >= 2 && p.getFirst().equals("topics")) {
            String topic = p.get(1);
            if (p.size() == 2) {
                if (method.equals("GET")) {
                    return Response.ok(topic(topic));
                }
                if (method.equals("DELETE")) {
                    broker.topicAdmin().deleteTopic(topic);
                    return Response.ok(Map.of("status", "OK", "topic", topic, "message", "Topic deleted"));
                }
                throw methodNotAllowed();
            }
            if (p.size() == 3 && p.get(2).equals("messages")) {
                if (!method.equals("POST")) {
                    throw methodNotAllowed();
                }
                return Response.ok(publish(topic, readBody(exchange)));
            }
            if (p.size() == 5 && p.get(2).equals("partitions") && p.get(4).equals("messages")) {
                if (!method.equals("GET")) {
                    throw methodNotAllowed();
                }
                int partition = parseInt(p.get(3), "partition");
                Consumer.FetchResult result = broker.consumer().fetch(topic, partition,
                        longParam(query, "offset", 0), intParam(query, "limit", 100));
                return Response.ok(result);
            }
        }
        throw new HttpError(404, ErrorCode.INVALID_REQUEST, "Unknown endpoint: " + String.join("/", path));
    }

    @FunctionalInterface
    private interface Body {
        Object get() throws Exception;
    }

    private static Response get(String method, Body body) throws Exception {
        if (!method.equals("GET")) {
            throw methodNotAllowed();
        }
        return Response.ok(body.get());
    }

    // ------------------------------------------------------------------ endpoints

    private Map<String, Object> health() {
        Map<String, Object> health = new LinkedHashMap<>();
        health.put("status", "UP");
        health.put("brokerId", broker.brokerId());
        health.put("clusterName", broker.config().cluster().getClusterName());
        health.put("controller", broker.controller().currentControllerId());
        health.put("isController", broker.controller().isActive());
        health.put("metadataVersion", broker.metadataManager().version());
        health.put("uptimeMs", System.currentTimeMillis() - broker.startedAt());
        return health;
    }

    private Map<String, Object> config() {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("brokerId", broker.brokerId());
        config.put("clusterName", broker.config().cluster().getClusterName());
        config.put("settings", broker.config().describe());
        return config;
    }

    private Map<String, Object> cluster() {
        BrokerRegistry registry = broker.registry();
        Map<String, BrokerRegistry.BrokerHealth> health = registry.getAllHealth();
        List<Map<String, Object>> brokers = new ArrayList<>();
        registry.getAllBrokers().forEach((id, metadata) -> {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("brokerId", id);
            entry.put("host", metadata.host());
            entry.put("port", metadata.clientPort());
            entry.put("internalPort", metadata.internalPort());
            entry.put("httpPort", metadata.httpPort());
            entry.put("status", registry.getStatus(id));
            entry.put("health", health.get(id));
            brokers.add(entry);
        });
        ClusterMetadata metadata = broker.metadataManager().current();
        long underReplicated = metadata.topics().values().stream()
                .flatMap(t -> t.partitions().stream())
                .filter(PartitionMetadata::isUnderReplicated)
                .count();
        long offline = metadata.topics().values().stream()
                .flatMap(t -> t.partitions().stream())
                .filter(part -> part.leader() == null)
                .count();
        Map<String, Object> cluster = new LinkedHashMap<>();
        cluster.put("clusterName", broker.config().cluster().getClusterName());
        cluster.put("servedBy", broker.brokerId());
        cluster.put("controller", broker.controller().currentControllerId());
        cluster.put("hasQuorum", broker.controller().hasQuorum());
        cluster.put("metadataVersion", metadata.version());
        cluster.put("brokers", brokers);
        cluster.put("topicCount", metadata.topics().size());
        cluster.put("underReplicatedPartitions", underReplicated);
        cluster.put("offlinePartitions", offline);
        return cluster;
    }

    /** This broker's report plus every reachable peer's; unreachable peers are reported with an error. */
    private Map<String, Object> clusterStatus() {
        Map<String, Object> reports = new LinkedHashMap<>();
        for (String id : broker.config().cluster().getBrokers().keySet()) {
            if (id.equals(broker.brokerId())) {
                reports.put(id, json.valueToTree(broker.statusReport()));
                continue;
            }
            try {
                JsonNode response = broker.interBrokerClient()
                        .send(id, broker.interBrokerClient().request("BROKER_STATUS"), PEER_STATUS_TIMEOUT_MS);
                reports.put(id, response.get("status"));
            } catch (Exception e) {
                ObjectNode failure = json.createObjectNode()
                        .put("brokerId", id)
                        .put("error", e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
                failure.put("status", String.valueOf(broker.registry().getStatus(id)));
                reports.put(id, failure);
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("servedBy", broker.brokerId());
        result.put("timestamp", System.currentTimeMillis());
        result.put("brokers", reports);
        return result;
    }

    private Map<String, Object> metrics(int seconds) {
        BrokerStats stats = broker.stats();
        Map<String, Object> metrics = new LinkedHashMap<>();
        metrics.put("brokerId", broker.brokerId());
        metrics.put("totals", stats.totals());
        metrics.put("history", stats.history(seconds));
        return metrics;
    }

    private List<Map<String, Object>> topics() {
        List<Map<String, Object>> topics = new ArrayList<>();
        for (TopicMetadata topic : broker.metadataManager().current().topics().values()) {
            topics.add(describeTopic(topic, false));
        }
        return topics;
    }

    private Map<String, Object> topic(String name) {
        return describeTopic(broker.metadataManager().requireTopic(name), true);
    }

    private Map<String, Object> describeTopic(TopicMetadata topic, boolean withOffsets) {
        List<Map<String, Object>> partitions = new ArrayList<>();
        for (PartitionMetadata partition : topic.partitions()) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("partition", partition.partition());
            entry.put("leader", partition.leader());
            entry.put("leaderEpoch", partition.leaderEpoch());
            entry.put("replicas", partition.replicas());
            entry.put("isr", partition.isr());
            entry.put("underReplicated", partition.isUnderReplicated());
            if (withOffsets) {
                try {
                    ReplicaManager.PartitionOffsets offsets =
                            broker.consumer().offsets(topic.name(), partition.partition());
                    entry.put("logStartOffset", offsets.logStartOffset());
                    entry.put("highWatermark", offsets.highWatermark());
                    entry.put("logEndOffset", offsets.logEndOffset());
                } catch (Exception e) {
                    entry.put("offsetsError", e.getMessage());
                }
            }
            partitions.add(entry);
        }
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("topic", topic.name());
        entry.put("replicationFactor", topic.replicationFactor());
        entry.put("partitionCount", topic.partitions().size());
        entry.put("partitions", partitions);
        return entry;
    }

    private Response createTopic(JsonNode body) {
        String name = requiredText(body, "name");
        int partitions = body.hasNonNull("partitions")
                ? requiredInt(body, "partitions")
                : broker.config().defaultPartitions();
        Integer replicationFactor = body.hasNonNull("replicationFactor") ? requiredInt(body, "replicationFactor") : null;
        TopicMetadata created = broker.topicAdmin().createTopic(name, partitions, replicationFactor);
        return new Response(201, describeTopic(created, false));
    }

    private Map<String, Object> publish(String topic, JsonNode body) throws IOException {
        JsonNode value = body.get("value");
        if (value == null || !value.isTextual()) {
            throw new IllegalArgumentException("Missing or invalid field: value");
        }
        JsonNode key = body.get("key");
        if (key != null && !key.isNull() && !key.isTextual()) {
            throw new IllegalArgumentException("'key' must be a string or null");
        }
        int acks = body.hasNonNull("acks")
                ? org.blackbox.broker.BrokerConfig.parseAcks(body.get("acks").asText())
                : broker.config().defaultAcks();
        Producer.SendResult result = broker.producer().send(new Producer.ProduceRequest(
                topic,
                body.hasNonNull("partition") ? requiredInt(body, "partition") : null,
                key == null || key.isNull() ? null : key.asText(),
                value.asText(),
                null,
                acks,
                null,
                LogRecord.NO_SEQUENCE,
                null));
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", "OK");
        response.put("topic", result.topic());
        response.put("partition", result.partition());
        response.put("offset", result.offset());
        response.put("leader", result.leader());
        return response;
    }

    // ------------------------------------------------------------------ helpers

    private JsonNode readBody(HttpExchange exchange) throws IOException {
        try (InputStream in = exchange.getRequestBody()) {
            byte[] bytes = in.readNBytes(MAX_BODY_BYTES + 1);
            if (bytes.length > MAX_BODY_BYTES) {
                throw new HttpError(413, ErrorCode.INVALID_REQUEST, "Request body too large");
            }
            if (bytes.length == 0) {
                throw new IllegalArgumentException("A JSON request body is required");
            }
            JsonNode body = json.readTree(bytes);
            if (body == null || !body.isObject()) {
                throw new IllegalArgumentException("The request body must be a JSON object");
            }
            return body;
        }
    }

    private static List<String> segments(String rawPath) {
        List<String> segments = new ArrayList<>();
        for (String part : rawPath.split("/")) {
            if (!part.isEmpty()) {
                segments.add(URLDecoder.decode(part, StandardCharsets.UTF_8));
            }
        }
        return segments;
    }

    private static Map<String, String> query(String rawQuery) {
        Map<String, String> params = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return params;
        }
        for (String pair : rawQuery.split("&")) {
            int eq = pair.indexOf('=');
            String name = URLDecoder.decode(eq < 0 ? pair : pair.substring(0, eq), StandardCharsets.UTF_8);
            String value = eq < 0 ? "" : URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
            params.put(name, value);
        }
        return params;
    }

    private static int intParam(Map<String, String> query, String name, int defaultValue) {
        String value = query.get(name);
        return value == null || value.isBlank() ? defaultValue : parseInt(value, name);
    }

    private static long longParam(Map<String, String> query, String name, long defaultValue) {
        String value = query.get(name);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid number for " + name + ": " + value);
        }
    }

    private static int parseInt(String value, String name) {
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid integer for " + name + ": " + value);
        }
    }

    private static String requiredText(JsonNode body, String field) {
        JsonNode value = body.get(field);
        if (value == null || !value.isTextual() || value.asText().isBlank()) {
            throw new IllegalArgumentException("Missing or invalid field: " + field);
        }
        return value.asText();
    }

    private static int requiredInt(JsonNode body, String field) {
        JsonNode value = body.get(field);
        if (value == null || !value.isIntegralNumber() || !value.canConvertToInt()) {
            throw new IllegalArgumentException("Missing or invalid integer field: " + field);
        }
        return value.intValue();
    }

    private static ErrorCode errorCode(Exception e) {
        if (e instanceof BrokerException be) {
            return be.code();
        }
        if (e instanceof ConsumerGroupManager.UnknownMemberException) {
            return ErrorCode.UNKNOWN_MEMBER;
        }
        if (e instanceof IllegalArgumentException || e instanceof IllegalStateException
                || e instanceof com.fasterxml.jackson.core.JsonProcessingException) {
            return ErrorCode.INVALID_REQUEST;
        }
        return ErrorCode.INTERNAL_ERROR;
    }

    static int httpStatus(ErrorCode code) {
        return switch (code) {
            case INVALID_REQUEST, INVALID_REPLICATION_FACTOR, OFFSET_OUT_OF_RANGE, OUT_OF_ORDER_SEQUENCE -> 400;
            case UNKNOWN_TOPIC, UNKNOWN_PARTITION, GROUP_NOT_FOUND, UNKNOWN_MEMBER -> 404;
            case TOPIC_ALREADY_EXISTS -> 409;
            case INTERNAL_ERROR, NOT_REPLICA -> 500;
            case REQUEST_TIMED_OUT -> 504;
            default -> 503;
        };
    }

    private static Map<String, Object> error(ErrorCode code, String message) {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("status", "ERROR");
        error.put("errorCode", code.name());
        error.put("retriable", code.retriable());
        error.put("message", message);
        return error;
    }

    private static HttpError methodNotAllowed() {
        return new HttpError(405, ErrorCode.INVALID_REQUEST, "Method not allowed");
    }

    private static final class HttpError extends RuntimeException {
        final int status;
        final ErrorCode code;

        HttpError(int status, ErrorCode code, String message) {
            super(message);
            this.status = status;
            this.code = code;
        }
    }

    @Override
    public synchronized void close() {
        if (server != null) {
            server.stop(0);
            server = null;
        }
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }
    }
}
