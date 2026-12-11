package org.blackbox.broker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.blackbox.cluster.BrokerMetadata;
import org.blackbox.cluster.BrokerRegistry;
import org.blackbox.cluster.ClusterController;
import org.blackbox.cluster.ClusterMetadata;
import org.blackbox.cluster.InterBrokerServer;
import org.blackbox.cluster.MetadataManager;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;
import org.blackbox.consumer.Consumer;
import org.blackbox.producer.Producer;
import org.blackbox.replication.ReplicaManager;
import org.blackbox.storage.LogRecord;
import org.blackbox.storage.PartitionLog;
import org.blackbox.topic.TopicPartition;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

/** Dispatches authenticated inter-broker requests to broker components. */
final class BrokerRequestHandler implements InterBrokerServer.Handler {

    private final ObjectMapper json = new ObjectMapper();
    private final BrokerMetadata localMetadata;
    private final BrokerRegistry registry;
    private final MetadataManager metadataManager;
    private final ClusterController controller;
    private final ReplicaManager replicaManager;
    private final Producer producer;
    private final Consumer consumer;
    private final Supplier<BrokerStatusReport> statusReport;

    BrokerRequestHandler(
            BrokerMetadata localMetadata,
            BrokerRegistry registry,
            MetadataManager metadataManager,
            ClusterController controller,
            ReplicaManager replicaManager,
            Producer producer,
            Consumer consumer,
            Supplier<BrokerStatusReport> statusReport
    ) {
        this.localMetadata = localMetadata;
        this.registry = registry;
        this.metadataManager = metadataManager;
        this.controller = controller;
        this.replicaManager = replicaManager;
        this.producer = producer;
        this.consumer = consumer;
        this.statusReport = statusReport;
    }

    @Override
    public JsonNode handle(String from, String type, JsonNode request) throws Exception {
        return switch (type) {
            case "PING" -> json.createObjectNode()
                    .put("type", "PONG")
                    .put("brokerId", localMetadata.brokerId())
                    .put("metadataVersion", metadataManager.version());
            case "GET_METADATA" -> response("BROKER_METADATA").set("broker", json.valueToTree(localMetadata));
            case "GET_CLUSTER_METADATA" -> response("CLUSTER_METADATA")
                    .set("brokers", json.valueToTree(registry.getAllBrokers().values()));
            case "GET_TOPIC_METADATA" -> response("TOPIC_METADATA")
                    .set("metadata", json.valueToTree(metadataManager.current()));
            case "UPDATE_METADATA" -> {
                ClusterMetadata incoming = json.treeToValue(request.get("metadata"), ClusterMetadata.class);
                boolean applied = metadataManager.apply(incoming, from);
                yield response("METADATA_ACK")
                        .put("applied", applied)
                        .put("version", metadataManager.version());
            }
            case "CONTROLLER_REQUEST" -> response("CONTROLLER_RESPONSE").set("result",
                    controller.handleRequest(request.path("operation").asText(), request.path("payload")));
            case "REPLICA_FETCH" -> replicaFetch(from, request);
            case "EPOCH_END_OFFSET" -> {
                PartitionLog.EpochEndOffset end = replicaManager.handleEpochEndOffset(
                        partitionOf(request), request.path("leaderEpoch").asInt(), request.path("requestedEpoch").asInt());
                yield response("EPOCH_END_OFFSET").put("epoch", end.epoch()).put("endOffset", end.endOffset());
            }
            case "PRODUCE" -> {
                Producer.SendResult result = producer.sendLocal(new Producer.ProduceRequest(
                        request.path("topic").asText(),
                        request.path("partition").asInt(),
                        textOrNull(request, "key"),
                        request.path("value").asText(),
                        request.hasNonNull("timestamp") ? request.get("timestamp").asLong() : null,
                        request.path("acks").asInt(1),
                        textOrNull(request, "producerId"),
                        request.path("sequence").asLong(LogRecord.NO_SEQUENCE),
                        null));
                yield ((ObjectNode) json.valueToTree(result)).put("type", "PRODUCE_RESULT");
            }
            case "FETCH" -> {
                Consumer.FetchResult result = consumer.fetchLocal(
                        request.path("topic").asText(), request.path("partition").asInt(),
                        request.path("offset").asLong(), request.path("limit").asInt(100));
                yield ((ObjectNode) json.valueToTree(result)).put("type", "FETCH_RESULT");
            }
            case "PARTITION_OFFSETS" -> ((ObjectNode) json.valueToTree(replicaManager.offsets(partitionOf(request))))
                    .put("type", "PARTITION_OFFSETS");
            case "BROKER_STATUS" -> response("BROKER_STATUS").set("status", json.valueToTree(statusReport.get()));
            default -> throw new BrokerException(ErrorCode.INVALID_REQUEST, "UNKNOWN_COMMAND: " + type);
        };
    }

    private JsonNode replicaFetch(String follower, JsonNode request) throws Exception {
        List<ReplicaManager.FetchRequestPartition> partitions = new ArrayList<>();
        for (JsonNode node : request.path("partitions")) {
            partitions.add(new ReplicaManager.FetchRequestPartition(
                    node.path("topic").asText(),
                    node.path("partition").asInt(),
                    node.path("leaderEpoch").asInt(),
                    node.path("fetchOffset").asLong()));
        }
        long maxWait = Math.min(5_000, Math.max(0, request.path("maxWaitMs").asLong(0)));
        int maxBytes = Math.max(1024, request.path("maxBytes").asInt(1024 * 1024));
        List<ReplicaManager.FetchResponsePartition> responses =
                replicaManager.handleReplicaFetch(follower, partitions, maxWait, maxBytes);
        return response("REPLICA_FETCH_RESULT").set("partitions", json.valueToTree(responses));
    }

    private ObjectNode response(String type) {
        return json.createObjectNode().put("type", type);
    }

    private static TopicPartition partitionOf(JsonNode request) {
        return new TopicPartition(request.path("topic").asText(), request.path("partition").asInt());
    }

    private static String textOrNull(JsonNode request, String field) {
        JsonNode node = request.get(field);
        return node == null || node.isNull() ? null : node.asText();
    }
}
