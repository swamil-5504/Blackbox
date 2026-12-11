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
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Server side of the inter-broker protocol. A connection starts with a JSON
 * handshake that checks the cluster name and rejects self-connections; every
 * following line is a JSON request dispatched to the {@link Handler}.
 */
public class InterBrokerServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(InterBrokerServer.class);

    /** Handles one authenticated request and returns the response object. */
    @FunctionalInterface
    public interface Handler {
        JsonNode handle(String fromBrokerId, String type, JsonNode request) throws Exception;
    }

    private final BrokerMetadata metadata;
    private final Handler handler;
    private final ObjectMapper json = new ObjectMapper();
    private final Set<Socket> connections = ConcurrentHashMap.newKeySet();
    private ServerSocket serverSocket;
    private volatile boolean running;

    public InterBrokerServer(BrokerMetadata metadata, Handler handler) {
        this.metadata = metadata;
        this.handler = handler;
    }

    /** Binds the internal port and accepts connections on a background thread. */
    public synchronized void start() throws IOException {
        serverSocket = new ServerSocket();
        serverSocket.setReuseAddress(true);
        serverSocket.bind(new InetSocketAddress(metadata.internalPort()));
        running = true;
        Thread.ofPlatform().name("inter-broker-acceptor-" + metadata.brokerId()).daemon(true).start(this::acceptLoop);
        log.info("Inter-broker server listening on port {}", metadata.internalPort());
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket socket = serverSocket.accept();
                connections.add(socket);
                Thread.ofVirtual().name("inter-broker-conn-" + socket.getPort()).start(() -> handleConnection(socket));
            } catch (IOException e) {
                if (running) {
                    log.error("Inter-broker accept failed: {}", e.getMessage());
                }
            }
        }
    }

    private void handleConnection(Socket socket) {
        String remoteBrokerId = null;
        try (socket;
             BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
             Writer writer = new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8)) {

            socket.setKeepAlive(true);
            socket.setTcpNoDelay(true);

            String first = reader.readLine();
            if (first == null) {
                return;
            }
            JsonNode handshake;
            try {
                handshake = json.readTree(first);
            } catch (IOException e) {
                write(writer, error(ErrorCode.INVALID_REQUEST, "INVALID_HANDSHAKE"));
                return;
            }
            if (!"HANDSHAKE".equals(handshake.path("type").asText())
                    || handshake.path("brokerId").asText().isBlank()) {
                write(writer, error(ErrorCode.INVALID_REQUEST, "INVALID_HANDSHAKE"));
                return;
            }
            remoteBrokerId = handshake.path("brokerId").asText();
            if (!metadata.clusterName().equals(handshake.path("clusterName").asText())) {
                write(writer, error(ErrorCode.INVALID_REQUEST, "CLUSTER_MISMATCH"));
                return;
            }
            if (metadata.brokerId().equals(remoteBrokerId)) {
                write(writer, error(ErrorCode.INVALID_REQUEST, "SELF_CONNECTION"));
                return;
            }
            write(writer, json.createObjectNode()
                    .put("type", "HANDSHAKE_OK")
                    .put("brokerId", metadata.brokerId())
                    .put("clusterName", metadata.clusterName()));
            log.debug("Broker {} connected", remoteBrokerId);

            String line;
            while (running && (line = reader.readLine()) != null) {
                JsonNode response;
                try {
                    JsonNode request = json.readTree(line);
                    String type = request.path("type").asText();
                    response = handler.handle(remoteBrokerId, type, request);
                } catch (BrokerException e) {
                    ObjectNode error = error(e.code(), e.getMessage());
                    if (!e.details().isEmpty()) {
                        error.set("details", json.valueToTree(e.details()));
                    }
                    response = error;
                } catch (IllegalArgumentException e) {
                    response = error(ErrorCode.INVALID_REQUEST, e.getMessage());
                } catch (Exception e) {
                    log.error("Inter-broker request from {} failed", remoteBrokerId, e);
                    response = error(ErrorCode.INTERNAL_ERROR, e.getMessage() == null ? e.toString() : e.getMessage());
                }
                write(writer, response);
            }
        } catch (SocketException e) {
            log.debug("Inter-broker connection from {} closed: {}", remoteBrokerId, e.getMessage());
        } catch (IOException e) {
            if (running) {
                log.warn("Inter-broker connection error from {}: {}", remoteBrokerId, e.getMessage());
            }
        } finally {
            connections.remove(socket);
        }
    }

    private ObjectNode error(ErrorCode code, String message) {
        ObjectNode node = json.createObjectNode().put("type", "ERROR").put("code", code.name());
        node.put("message", message == null ? code.name() : message);
        return node;
    }

    private void write(Writer writer, JsonNode response) throws IOException {
        writer.write(json.writeValueAsString(response));
        writer.write('\n');
        writer.flush();
    }

    @Override
    public synchronized void close() {
        running = false;
        try {
            if (serverSocket != null) {
                serverSocket.close();
            }
        } catch (IOException e) {
            log.debug("Error closing inter-broker server: {}", e.getMessage());
        }
        for (Socket socket : connections) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // closing anyway
            }
        }
        connections.clear();
    }
}
