package org.blackbox.producer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.blackbox.broker.BrokerConfig;
import org.blackbox.cluster.InterBrokerClient;
import org.blackbox.cluster.MetadataManager;
import org.blackbox.cluster.PartitionMetadata;
import org.blackbox.cluster.TopicMetadata;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;
import org.blackbox.metrics.BrokerStats;
import org.blackbox.replication.ReplicaManager;
import org.blackbox.storage.LogRecord;
import org.blackbox.topic.TopicPartition;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Broker-side produce path: selects the partition, then appends on this
 * broker if it leads the partition or forwards the request to the leader
 * (one hop). Errors carry codes so clients can refresh metadata and retry.
 */
public class Producer {

    /**
     * @param partition   explicit partition, or null to use the partitioner
     * @param acks        0, 1 or -1 (all)
     * @param producerId  idempotent producer ID, or null
     * @param sequence    per-partition sequence number for idempotent producers
     * @param partitioner key-hash or round-robin, or null for the broker default
     */
    public record ProduceRequest(
            String topic,
            Integer partition,
            String key,
            String value,
            Long timestamp,
            int acks,
            String producerId,
            long sequence,
            String partitioner
    ) {
        public ProduceRequest {
            if (topic == null || topic.isBlank()) {
                throw new IllegalArgumentException("Missing or invalid field: topic");
            }
            if (value == null) {
                throw new IllegalArgumentException("Missing or invalid field: value");
            }
            if (acks != 0 && acks != 1 && acks != -1) {
                throw new IllegalArgumentException("acks must be 0, 1 or all");
            }
            if (producerId != null && (producerId.isBlank() || producerId.length() > 200 || sequence < 0)) {
                throw new IllegalArgumentException("Idempotent produce requires a producerId and a non-negative sequence");
            }
        }

        public static ProduceRequest simple(String topic, String key, String value, int acks) {
            return new ProduceRequest(topic, null, key, value, null, acks, null, LogRecord.NO_SEQUENCE, null);
        }

        ProduceRequest toPartition(int chosen) {
            return new ProduceRequest(topic, chosen, key, value, timestamp, acks, producerId, sequence, partitioner);
        }
    }

    public record SendResult(String topic, int partition, long offset, boolean duplicate, String leader, int acks) {
    }

    private final String localBrokerId;
    private final MetadataManager metadataManager;
    private final ReplicaManager replicaManager;
    private final InterBrokerClient client;
    private final BrokerConfig config;
    private final BrokerStats stats;
    private final Partitioner defaultPartitioner;
    private final Map<String, Partitioner> partitioners = new ConcurrentHashMap<>();

    public Producer(
            String localBrokerId,
            MetadataManager metadataManager,
            ReplicaManager replicaManager,
            InterBrokerClient client,
            BrokerConfig config,
            BrokerStats stats
    ) {
        this.localBrokerId = localBrokerId;
        this.metadataManager = metadataManager;
        this.replicaManager = replicaManager;
        this.client = client;
        this.config = config;
        this.stats = stats;
        this.defaultPartitioner = Partitioner.byName(config.partitioner());
        partitioners.put(defaultPartitioner.name(), defaultPartitioner);
    }

    public SendResult send(ProduceRequest request) throws IOException {
        TopicMetadata topic = metadataManager.requireTopic(request.topic());
        int partition = choosePartition(request, topic.partitions().size());
        PartitionMetadata metadata = topic.partition(partition);
        if (metadata.leader() == null) {
            stats.recordProduceError();
            throw new BrokerException(ErrorCode.LEADER_NOT_AVAILABLE,
                    request.topic() + "-" + partition + " has no available leader");
        }
        ProduceRequest routed = request.toPartition(partition);
        long started = System.nanoTime();
        try {
            SendResult result = metadata.leader().equals(localBrokerId)
                    ? sendLocal(routed)
                    : forward(metadata.leader(), routed);
            stats.recordProduceLatency((System.nanoTime() - started) / 1_000);
            return result;
        } catch (BrokerException | IOException e) {
            stats.recordProduceError();
            throw e;
        }
    }

    int choosePartition(ProduceRequest request, int partitionCount) {
        if (request.partition() != null) {
            if (request.partition() < 0 || request.partition() >= partitionCount) {
                throw new BrokerException(ErrorCode.UNKNOWN_PARTITION, "Invalid partition number: " + request.partition());
            }
            return request.partition();
        }
        Partitioner partitioner = request.partitioner() == null
                ? defaultPartitioner
                : partitioners.computeIfAbsent(request.partitioner(), Partitioner::byName);
        if (request.producerId() != null && (request.key() == null || partitioner instanceof Partitioner.RoundRobin)) {
            throw new BrokerException(ErrorCode.INVALID_REQUEST,
                    "Idempotent produce needs a deterministic partition: give an explicit partition or a key with key-hash");
        }
        return partitioner.partition(request.topic(), request.key(), partitionCount);
    }

    /** Appends on this broker, which must lead the partition. */
    public SendResult sendLocal(ProduceRequest request) throws IOException {
        if (request.partition() == null) {
            throw new BrokerException(ErrorCode.INVALID_REQUEST, "partition is required");
        }
        TopicPartition tp = new TopicPartition(request.topic(), request.partition());
        long timestamp = request.timestamp() == null ? System.currentTimeMillis() : request.timestamp();
        var future = replicaManager.appendAsLeader(tp, request.key(), request.value(), timestamp,
                request.acks(), request.producerId(), request.sequence(), config.produceTimeoutMs());
        try {
            ReplicaManager.ProduceResult result = future.get(config.produceTimeoutMs() + 1_000, TimeUnit.MILLISECONDS);
            return new SendResult(result.topic(), result.partition(), result.offset(), result.duplicate(),
                    result.leader(), request.acks());
        } catch (ExecutionException e) {
            if (e.getCause() instanceof BrokerException broker) {
                throw broker;
            }
            throw new IOException(e.getCause());
        } catch (TimeoutException e) {
            throw new BrokerException(ErrorCode.REQUEST_TIMED_OUT, "Produce request timed out");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BrokerException(ErrorCode.REQUEST_TIMED_OUT, "Interrupted while waiting for acknowledgement");
        }
    }

    private SendResult forward(String leader, ProduceRequest request) throws IOException {
        ObjectNode message = client.request("PRODUCE")
                .put("topic", request.topic())
                .put("partition", request.partition())
                .put("value", request.value())
                .put("acks", request.acks())
                .put("sequence", request.sequence());
        message.put("key", request.key());
        message.put("producerId", request.producerId());
        if (request.timestamp() != null) {
            message.put("timestamp", request.timestamp());
        }
        JsonNode response;
        try {
            response = client.send(leader, message, (int) config.produceTimeoutMs() + 3_000);
        } catch (IOException e) {
            throw new BrokerException(ErrorCode.BROKER_NOT_AVAILABLE,
                    "Leader " + leader + " of " + request.topic() + "-" + request.partition() + " is unreachable: "
                            + e.getMessage(), Map.of("leader", leader));
        }
        return new SendResult(
                response.path("topic").asText(),
                response.path("partition").asInt(),
                response.path("offset").asLong(),
                response.path("duplicate").asBoolean(),
                response.path("leader").asText(),
                request.acks()
        );
    }
}
