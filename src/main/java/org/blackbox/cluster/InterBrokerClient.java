package org.blackbox.cluster;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * Client side of the inter-broker protocol: newline-delimited JSON requests
 * over authenticated (handshaken) TCP connections to each peer's internal port.
 *
 * <p>Connections are pooled per peer. A request borrows an idle connection
 * or opens a new one, so slow requests (a replica long-poll, an
 * {@code acks=all} produce) never block unrelated traffic such as heartbeats.
 * A connection that fails is closed and the next request reconnects.</p>
 */
public class InterBrokerClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(InterBrokerClient.class);
    private static final int MAX_IDLE_PER_PEER = 8;
    private static final int DEFAULT_TIMEOUT_MS = 5_000;

    private final String brokerId;
    private final String clusterName;
    private final ObjectMapper json = new ObjectMapper();
    private final Map<String, InetSocketAddress> addresses = new ConcurrentHashMap<>();
    private final Map<String, Deque<PeerConnection>> idle = new ConcurrentHashMap<>();
    private final int connectTimeoutMs;
    private volatile boolean closed;

    public InterBrokerClient(String brokerId, String clusterName) {
        this(brokerId, clusterName, 3_000);
    }

    public InterBrokerClient(String brokerId, String clusterName, int connectTimeoutMs) {
        this.brokerId = brokerId;
        this.clusterName = clusterName;
        this.connectTimeoutMs = connectTimeoutMs;
    }

    public void registerPeer(String remoteBrokerId, String host, int internalPort) {
        InetSocketAddress address = new InetSocketAddress(host, internalPort);
        InetSocketAddress previous = addresses.put(remoteBrokerId, address);
        if (previous != null && !previous.equals(address)) {
            closeIdle(remoteBrokerId);
        }
    }

    /** Registers the peer and establishes a connection, retrying with a delay. */
    public void connectWithRetry(String remoteBrokerId, String host, int port, int maxAttempts, long retryDelayMillis)
            throws InterruptedException {
        registerPeer(remoteBrokerId, host, port);
        for (int attempt = 1; attempt <= maxAttempts && !closed; attempt++) {
            try {
                release(remoteBrokerId, connect(remoteBrokerId));
                log.info("Connection established with {} at {}:{}", remoteBrokerId, host, port);
                return;
            } catch (Exception e) {
                if (attempt == maxAttempts) {
                    log.warn("Could not connect to {} after {} attempts: {}", remoteBrokerId, maxAttempts, e.getMessage());
                    return;
                }
                Thread.sleep(retryDelayMillis);
            }
        }
    }

    /**
     * Sends a request and returns the response.
     *
     * @throws BrokerException if the peer answered with an error
     * @throws IOException     if the peer could not be reached or did not answer in time
     */
    public JsonNode send(String remoteBrokerId, ObjectNode request, int timeoutMs) throws IOException {
        if (closed) {
            throw new IOException("Inter-broker client is closed");
        }
        PeerConnection connection = borrow(remoteBrokerId);
        String line;
        try {
            line = connection.exchange(json.writeValueAsString(request), timeoutMs);
        } catch (IOException | RuntimeException e) {
            connection.close();
            if (e instanceof SocketTimeoutException) {
                throw new IOException("Request " + request.path("type").asText() + " to " + remoteBrokerId
                        + " timed out after " + timeoutMs + " ms", e);
            }
            throw e instanceof IOException io ? io : new IOException(e.getMessage(), e);
        }
        release(remoteBrokerId, connection);

        JsonNode response = json.readTree(line);
        if ("ERROR".equals(response.path("type").asText())) {
            ErrorCode code;
            try {
                code = ErrorCode.valueOf(response.path("code").asText("INTERNAL_ERROR"));
            } catch (IllegalArgumentException e) {
                code = ErrorCode.INTERNAL_ERROR;
            }
            Map<String, Object> details = response.has("details")
                    ? json.convertValue(response.get("details"), new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {
                    })
                    : Map.<String, Object>of();
            throw new BrokerException(code, response.path("message").asText("Request failed"), details);
        }
        return response;
    }

    public JsonNode send(String remoteBrokerId, ObjectNode request) throws IOException {
        return send(remoteBrokerId, request, DEFAULT_TIMEOUT_MS);
    }

    public ObjectNode request(String type) {
        return json.createObjectNode().put("type", type);
    }

    public ObjectMapper json() {
        return json;
    }

    // ------------------------------------------------------------------ convenience requests

    /** @return the peer's metadata version */
    public long ping(String remoteBrokerId) throws IOException {
        JsonNode response = send(remoteBrokerId, request("PING"), 2_000);
        if (!"PONG".equals(response.path("type").asText())
                || !remoteBrokerId.equals(response.path("brokerId").asText())) {
            throw new IOException("Invalid PING response from " + remoteBrokerId + ": " + response);
        }
        return response.path("metadataVersion").asLong(0);
    }

    public BrokerMetadata getMetadata(String remoteBrokerId) throws IOException {
        JsonNode response = send(remoteBrokerId, request("GET_METADATA"));
        BrokerMetadata metadata = json.treeToValue(response.get("broker"), BrokerMetadata.class);
        if (!metadata.brokerId().equals(remoteBrokerId)) {
            throw new IOException("Metadata broker ID mismatch. Expected " + remoteBrokerId
                    + " but received " + metadata.brokerId());
        }
        if (!metadata.clusterName().equals(clusterName)) {
            throw new IOException("Cluster name mismatch from " + remoteBrokerId);
        }
        return metadata;
    }

    public List<BrokerMetadata> getClusterMetadata(String remoteBrokerId) throws IOException {
        JsonNode response = send(remoteBrokerId, request("GET_CLUSTER_METADATA"));
        List<BrokerMetadata> result = new ArrayList<>();
        for (JsonNode node : response.path("brokers")) {
            BrokerMetadata metadata = json.treeToValue(node, BrokerMetadata.class);
            if (!metadata.clusterName().equals(clusterName)) {
                throw new IOException("Invalid broker metadata from " + remoteBrokerId + ": " + node);
            }
            result.add(metadata);
        }
        return List.copyOf(result);
    }

    public ClusterMetadata getTopicMetadata(String remoteBrokerId) throws IOException {
        JsonNode response = send(remoteBrokerId, request("GET_TOPIC_METADATA"));
        return json.treeToValue(response.get("metadata"), ClusterMetadata.class);
    }

    /** Drops pooled connections to the peer and verifies a fresh one. */
    public BrokerMetadata reconnect(String remoteBrokerId, String host, int port) throws IOException {
        registerPeer(remoteBrokerId, host, port);
        closeIdle(remoteBrokerId);
        ping(remoteBrokerId);
        return getMetadata(remoteBrokerId);
    }

    /** Whether an idle pooled connection to the peer exists. */
    public boolean hasConnection(String remoteBrokerId) {
        Deque<PeerConnection> pool = idle.get(remoteBrokerId);
        return pool != null && !pool.isEmpty();
    }

    // ------------------------------------------------------------------ pooling

    private PeerConnection borrow(String remoteBrokerId) throws IOException {
        Deque<PeerConnection> pool = idle.get(remoteBrokerId);
        if (pool != null) {
            PeerConnection connection;
            while ((connection = pool.pollFirst()) != null) {
                if (connection.isUsable()) {
                    return connection;
                }
                connection.close();
            }
        }
        return connect(remoteBrokerId);
    }

    private void release(String remoteBrokerId, PeerConnection connection) {
        if (closed || !connection.isUsable()) {
            connection.close();
            return;
        }
        Deque<PeerConnection> pool = idle.computeIfAbsent(remoteBrokerId, k -> new ConcurrentLinkedDeque<>());
        if (pool.size() >= MAX_IDLE_PER_PEER) {
            connection.close();
        } else {
            pool.addFirst(connection);
        }
    }

    private void closeIdle(String remoteBrokerId) {
        Deque<PeerConnection> pool = idle.remove(remoteBrokerId);
        if (pool != null) {
            pool.forEach(PeerConnection::close);
        }
    }

    private PeerConnection connect(String remoteBrokerId) throws IOException {
        InetSocketAddress address = addresses.get(remoteBrokerId);
        if (address == null) {
            throw new IOException("No address registered for " + remoteBrokerId);
        }
        Socket socket = new Socket();
        try {
            socket.connect(address, connectTimeoutMs);
            socket.setKeepAlive(true);
            socket.setTcpNoDelay(true);
            PeerConnection connection = new PeerConnection(remoteBrokerId, socket);
            ObjectNode handshake = json.createObjectNode()
                    .put("type", "HANDSHAKE")
                    .put("brokerId", brokerId)
                    .put("clusterName", clusterName);
            JsonNode response = json.readTree(connection.exchange(json.writeValueAsString(handshake), connectTimeoutMs));
            if (!"HANDSHAKE_OK".equals(response.path("type").asText())
                    || !remoteBrokerId.equals(response.path("brokerId").asText())
                    || !clusterName.equals(response.path("clusterName").asText())) {
                throw new IOException("Invalid handshake response from " + remoteBrokerId + ": " + response);
            }
            return connection;
        } catch (IOException | RuntimeException e) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // already failing
            }
            throw e instanceof IOException io ? io : new IOException(e.getMessage(), e);
        }
    }

    @Override
    public void close() {
        closed = true;
        for (String peer : List.copyOf(idle.keySet())) {
            closeIdle(peer);
        }
    }

    private static final class PeerConnection {

        private final String remoteBrokerId;
        private final Socket socket;
        private final BufferedReader reader;
        private final Writer writer;

        PeerConnection(String remoteBrokerId, Socket socket) throws IOException {
            this.remoteBrokerId = remoteBrokerId;
            this.socket = socket;
            this.reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            this.writer = new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8);
        }

        synchronized String exchange(String request, int timeoutMs) throws IOException {
            socket.setSoTimeout(timeoutMs);
            writer.write(request);
            writer.write('\n');
            writer.flush();
            String response = reader.readLine();
            if (response == null) {
                throw new IOException("Connection to " + remoteBrokerId + " closed by peer");
            }
            return response;
        }

        boolean isUsable() {
            return socket.isConnected() && !socket.isClosed();
        }

        void close() {
            try {
                socket.close();
            } catch (IOException e) {
                log.debug("Error closing connection to {}: {}", remoteBrokerId, e.getMessage());
            }
        }
    }
}
