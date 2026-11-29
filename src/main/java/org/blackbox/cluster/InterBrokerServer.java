
package org.blackbox.cluster;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

public class InterBrokerServer {

    private final BrokerMetadata metadata;
    private final BrokerRegistry registry;
    private final int port;

    public InterBrokerServer(
            BrokerMetadata metadata,
            BrokerRegistry registry
    ) {
        this.metadata = metadata;
        this.registry = registry;
        this.port = metadata.internalPort();
    }

    public void start() throws Exception {

        try (ServerSocket serverSocket = new ServerSocket(port)) {

            System.out.println(
                    "Inter-broker server listening on port " + port
            );

            while (true) {

                Socket socket = serverSocket.accept();

                Thread clientThread = new Thread(
                        () -> handleConnection(socket)
                );

                clientThread.setName(
                        "inter-broker-client-" + socket.getPort()
                );

                clientThread.start();
            }
        }
    }

    private void handleConnection(Socket socket) {

        try (
                socket;
                BufferedReader reader = new BufferedReader(
                        new InputStreamReader(
                                socket.getInputStream(),
                                StandardCharsets.UTF_8
                        )
                );
                PrintWriter writer = new PrintWriter(
                        socket.getOutputStream(),
                        true
                )
        ) {

            socket.setKeepAlive(true);
            socket.setTcpNoDelay(true);

            String request = reader.readLine();

            if (request == null) {
                return;
            }

            String[] parts = request.split("\\|", -1);

            if (parts.length != 3
                    || !parts[0].equals("HANDSHAKE")) {

                writer.println("ERROR|INVALID_HANDSHAKE");
                return;
            }

            String remoteBrokerId = parts[1];
            String remoteClusterName = parts[2];

            if (!metadata.clusterName().equals(remoteClusterName)) {
                writer.println("ERROR|CLUSTER_MISMATCH");
                return;
            }

            if (metadata.brokerId().equals(remoteBrokerId)) {
                writer.println("ERROR|SELF_CONNECTION");
                return;
            }

            System.out.println(
                    "Broker " + remoteBrokerId
                            + " established persistent connection to "
                            + metadata.brokerId()
            );

            writer.println(
                    "HANDSHAKE_OK|"
                            + metadata.brokerId()
                            + "|"
                            + metadata.clusterName()
            );

            String message;

            while ((message = reader.readLine()) != null) {

                System.out.println(
                        "Received from " + remoteBrokerId
                                + ": " + message
                );

                if (message.equals("PING")) {

                    writer.println(
                            "PONG|" + metadata.brokerId()
                    );

                } else if (message.equals("GET_METADATA")) {

                    writer.println(
                            "METADATA|"
                                    + metadata.brokerId() + "|"
                                    + metadata.clusterName() + "|"
                                    + metadata.host() + "|"
                                    + metadata.clientPort() + "|"
                                    + metadata.internalPort()
                    );

                } else if (message.equals("GET_CLUSTER_METADATA")) {

                    StringBuilder response =
                            new StringBuilder("CLUSTER_METADATA");

                    registry.getAllBrokers().forEach(
                            (brokerId, brokerMetadata) -> {

                                response.append("|")
                                        .append(brokerMetadata.brokerId())
                                        .append(",")
                                        .append(brokerMetadata.clusterName())
                                        .append(",")
                                        .append(brokerMetadata.host())
                                        .append(",")
                                        .append(brokerMetadata.clientPort())
                                        .append(",")
                                        .append(brokerMetadata.internalPort());
                            }
                    );

                    writer.println(response);

                } else {

                    writer.println("ERROR|UNKNOWN_COMMAND");
                }
            }

            System.out.println(
                    "Broker " + remoteBrokerId
                            + " disconnected from "
                            + metadata.brokerId()
            );

        } catch (Exception e) {
            System.err.println(
                    "Inter-broker connection error: " + e.getMessage()
            );
        }
    }
}
