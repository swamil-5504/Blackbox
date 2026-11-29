
package org.blackbox.cluster;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class InterBrokerClient implements AutoCloseable {

    private final String brokerId;
    private final String clusterName;

    private final Map<String, PeerConnection> connections =
            new ConcurrentHashMap<>();

    public InterBrokerClient(
            String brokerId,
            String clusterName
    ) {
        this.brokerId = brokerId;
        this.clusterName = clusterName;
    }

    public void connectWithRetry(
            String remoteBrokerId,
            String host,
            int port,
            int maxAttempts,
            long retryDelayMillis
    ) throws InterruptedException {

        if (connections.containsKey(remoteBrokerId)) {
            return;
        }

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {

            try {
                PeerConnection connection =
                        connectToBroker(remoteBrokerId, host, port);

                PeerConnection existing =
                        connections.putIfAbsent(
                                remoteBrokerId,
                                connection
                        );

                if (existing != null) {
                    connection.close();
                }

                System.out.println(
                        "Persistent connection established with "
                                + remoteBrokerId
                                + " at " + host + ":" + port
                );

                return;

            } catch (Exception e) {

                if (attempt == maxAttempts) {
                    System.err.println(
                            "Could not connect to " + remoteBrokerId
                                    + " after " + maxAttempts
                                    + " attempts: " + e.getMessage()
                    );

                    return;
                }

                System.out.println(
                        "Connection to " + remoteBrokerId
                                + " failed. Retry " + (attempt + 1)
                                + "/" + maxAttempts
                                + " in " + retryDelayMillis + " ms"
                );

                Thread.sleep(retryDelayMillis);
            }
        }
    }

    private PeerConnection connectToBroker(
            String remoteBrokerId,
            String host,
            int port
    ) throws Exception {

        Socket socket = new Socket();

        try {
            socket.connect(
                    new InetSocketAddress(host, port),
                    3000
            );

            socket.setKeepAlive(true);
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(5000);

            BufferedReader reader = new BufferedReader(
                    new InputStreamReader(
                            socket.getInputStream(),
                            StandardCharsets.UTF_8
                    )
            );

            PrintWriter writer = new PrintWriter(
                    socket.getOutputStream(),
                    true
            );

            writer.println(
                    "HANDSHAKE|" + brokerId + "|" + clusterName
            );

            if (writer.checkError()) {
                throw new IllegalStateException(
                        "Failed to send handshake"
                );
            }

            String response = reader.readLine();

            if (response == null) {
                throw new IllegalStateException(
                        "No response from broker"
                );
            }

            String[] parts = response.split("\\|", -1);

            if (parts.length != 3
                    || !parts[0].equals("HANDSHAKE_OK")
                    || !parts[1].equals(remoteBrokerId)
                    || !parts[2].equals(clusterName)) {

                throw new IllegalStateException(
                        "Invalid handshake response: " + response
                );
            }

            return new PeerConnection(
                    remoteBrokerId,
                    socket,
                    reader,
                    writer
            );

        } catch (Exception e) {

            try {
                socket.close();
            } catch (Exception ignored) {
            }

            throw e;
        }
    }

    public void ping(String remoteBrokerId) throws Exception {

        PeerConnection connection =
                connections.get(remoteBrokerId);

        if (connection == null) {
            throw new IllegalStateException(
                    "No connection to " + remoteBrokerId
            );
        }

        try {
            connection.ping();

        } catch (Exception e) {
            connections.remove(remoteBrokerId, connection);
            connection.close();

            throw e;
        }
    }

    public BrokerMetadata getMetadata(
            String remoteBrokerId
    ) throws Exception {

        PeerConnection connection =
                connections.get(remoteBrokerId);

        if (connection == null) {
            throw new IllegalStateException(
                    "No connection to " + remoteBrokerId
            );
        }

        try {
            return connection.getMetadata(clusterName);

        } catch (Exception e) {
            connections.remove(remoteBrokerId, connection);
            connection.close();

            throw e;
        }
    }

    public List<BrokerMetadata> getClusterMetadata(
            String remoteBrokerId
    ) throws Exception {

        PeerConnection connection =
                connections.get(remoteBrokerId);

        if (connection == null) {
            throw new IllegalStateException(
                    "No connection to " + remoteBrokerId
            );
        }

        try {
            return connection.getClusterMetadata(clusterName);

        } catch (Exception e) {
            connections.remove(remoteBrokerId, connection);
            connection.close();

            throw e;
        }
    }

    public synchronized BrokerMetadata reconnect(
            String remoteBrokerId,
            String host,
            int port
    ) throws Exception {

        PeerConnection existing =
                connections.get(remoteBrokerId);

        if (existing != null) {
            try {
                existing.ping();
                return existing.getMetadata(clusterName);

            } catch (Exception e) {
                connections.remove(remoteBrokerId, existing);
                existing.close();
            }
        }

        System.out.println(
                "Attempting to reconnect to " + remoteBrokerId
        );

        PeerConnection newConnection =
                connectToBroker(remoteBrokerId, host, port);

        try {
            newConnection.ping();

            BrokerMetadata metadata =
                    newConnection.getMetadata(clusterName);

            PeerConnection previous =
                    connections.putIfAbsent(
                            remoteBrokerId,
                            newConnection
                    );

            if (previous != null) {
                newConnection.close();

                previous.ping();
                return previous.getMetadata(clusterName);
            }

            System.out.println(
                    "Successfully reconnected to " + remoteBrokerId
            );

            return metadata;

        } catch (Exception e) {
            connections.remove(remoteBrokerId, newConnection);
            newConnection.close();

            throw e;
        }
    }

    @Override
    public void close() {

        for (PeerConnection connection : connections.values()) {
            connection.close();
        }

        connections.clear();
    }

    private static class PeerConnection {

        private final String remoteBrokerId;
        private final Socket socket;
        private final BufferedReader reader;
        private final PrintWriter writer;

        private PeerConnection(
                String remoteBrokerId,
                Socket socket,
                BufferedReader reader,
                PrintWriter writer
        ) {
            this.remoteBrokerId = remoteBrokerId;
            this.socket = socket;
            this.reader = reader;
            this.writer = writer;
        }

        public synchronized void ping() throws Exception {

            if (socket.isClosed() || !socket.isConnected()) {
                throw new IllegalStateException(
                        "Connection to " + remoteBrokerId
                                + " is closed"
                );
            }

            writer.println("PING");

            if (writer.checkError()) {
                throw new IllegalStateException(
                        "Failed to send PING to " + remoteBrokerId
                );
            }

            String response = reader.readLine();

            if (!("PONG|" + remoteBrokerId).equals(response)) {
                throw new IllegalStateException(
                        "Invalid PING response from "
                                + remoteBrokerId + ": " + response
                );
            }

            System.out.println(
                    "PING successful: " + remoteBrokerId
            );
        }

        public synchronized BrokerMetadata getMetadata(
                String expectedClusterName
        ) throws Exception {

            if (socket.isClosed() || !socket.isConnected()) {
                throw new IllegalStateException(
                        "Connection to " + remoteBrokerId
                                + " is closed"
                );
            }

            writer.println("GET_METADATA");

            if (writer.checkError()) {
                throw new IllegalStateException(
                        "Failed to request metadata from "
                                + remoteBrokerId
                );
            }

            String response = reader.readLine();

            if (response == null) {
                throw new IllegalStateException(
                        "No metadata response from " + remoteBrokerId
                );
            }

            String[] parts = response.split("\\|", -1);

            if (parts.length != 6 || !parts[0].equals("METADATA")) {
                throw new IllegalStateException(
                        "Invalid metadata response from "
                                + remoteBrokerId + ": " + response
                );
            }

            String receivedBrokerId = parts[1];
            String receivedClusterName = parts[2];
            String host = parts[3];

            if (!receivedBrokerId.equals(remoteBrokerId)) {
                throw new IllegalStateException(
                        "Metadata broker ID mismatch. Expected "
                                + remoteBrokerId + " but received "
                                + receivedBrokerId
                );
            }

            if (!receivedClusterName.equals(expectedClusterName)) {
                throw new IllegalStateException(
                        "Cluster name mismatch from " + remoteBrokerId
                                + ". Expected " + expectedClusterName
                                + " but received " + receivedClusterName
                );
            }

            try {
                int clientPort = Integer.parseInt(parts[4]);
                int internalPort = Integer.parseInt(parts[5]);

                return new BrokerMetadata(
                        receivedBrokerId,
                        receivedClusterName,
                        host,
                        clientPort,
                        internalPort
                );

            } catch (NumberFormatException e) {
                throw new IllegalStateException(
                        "Invalid port in metadata response from "
                                + remoteBrokerId,
                        e
                );
            }
        }

        public synchronized List<BrokerMetadata> getClusterMetadata(
                String expectedClusterName
        ) throws Exception {

            if (socket.isClosed() || !socket.isConnected()) {
                throw new IllegalStateException(
                        "Connection to " + remoteBrokerId
                                + " is closed"
                );
            }

            writer.println("GET_CLUSTER_METADATA");

            if (writer.checkError()) {
                throw new IllegalStateException(
                        "Failed to request cluster metadata from "
                                + remoteBrokerId
                );
            }

            String response = reader.readLine();

            if (response == null) {
                throw new IllegalStateException(
                        "No cluster metadata response from "
                                + remoteBrokerId
                );
            }

            String[] entries = response.split("\\|", -1);

            if (!entries[0].equals("CLUSTER_METADATA")) {
                throw new IllegalStateException(
                        "Invalid cluster metadata response: " + response
                );
            }

            List<BrokerMetadata> result = new ArrayList<>();

            for (int i = 1; i < entries.length; i++) {

                String[] parts = entries[i].split(",", -1);

                if (parts.length != 5) {
                    throw new IllegalStateException(
                            "Invalid broker metadata entry: " + entries[i]
                    );
                }

                String receivedBrokerId = parts[0];
                String receivedClusterName = parts[1];
                String host = parts[2];

                if (receivedBrokerId.isBlank()
                        || !receivedClusterName.equals(expectedClusterName)
                        || host.isBlank()) {

                    throw new IllegalStateException(
                            "Invalid broker metadata values: " + entries[i]
                    );
                }

                try {
                    int clientPort = Integer.parseInt(parts[3]);
                    int internalPort = Integer.parseInt(parts[4]);

                    result.add(
                            new BrokerMetadata(
                                    receivedBrokerId,
                                    receivedClusterName,
                                    host,
                                    clientPort,
                                    internalPort
                            )
                    );

                } catch (NumberFormatException e) {
                    throw new IllegalStateException(
                            "Invalid port in broker metadata: " + entries[i],
                            e
                    );
                }
            }

            return List.copyOf(result);
        }

        public synchronized void close() {

            try {
                socket.close();

            } catch (Exception e) {
                System.err.println(
                        "Error closing connection to "
                                + remoteBrokerId + ": "
                                + e.getMessage()
                );
            }
        }
    }
}

