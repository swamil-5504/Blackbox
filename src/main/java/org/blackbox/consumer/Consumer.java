package org.blackbox.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.blackbox.cluster.InterBrokerClient;
import org.blackbox.cluster.MetadataManager;
import org.blackbox.cluster.PartitionMetadata;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;
import org.blackbox.metrics.BrokerStats;
import org.blackbox.replication.ReplicaManager;
import org.blackbox.storage.LogRecord;
import org.blackbox.topic.TopicPartition;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Broker-side fetch path. Reads are served by the partition leader and only
 * return committed records (below the high watermark); a broker that does not
 * lead the partition forwards the read to the leader.
 */
public class Consumer {

    public static final int MAX_FETCH_MESSAGES = 10_000;

    public record FetchedMessage(String topic, int partition, long offset, String key, String value, long timestamp) {
    }

    public record FetchResult(
            String topic,
            int partition,
            List<FetchedMessage> messages,
            long highWatermark,
            long logStartOffset,
            long logEndOffset,
            long nextOffset
    ) {
    }

    private final String localBrokerId;
    private final MetadataManager metadataManager;
    private final ReplicaManager replicaManager;
    private final InterBrokerClient client;
    private final OffsetManager offsetManager;
    private final BrokerStats stats;

    public Consumer(
            String localBrokerId,
            MetadataManager metadataManager,
            ReplicaManager replicaManager,
            InterBrokerClient client,
            OffsetManager offsetManager,
            BrokerStats stats
    ) {
        this.localBrokerId = localBrokerId;
        this.metadataManager = metadataManager;
        this.replicaManager = replicaManager;
        this.client = client;
        this.offsetManager = offsetManager;
        this.stats = stats;
    }

    /** Fetches committed messages starting at {@code offset} (clamped to the log start). */
    public FetchResult fetch(String topic, int partition, long offset, int maxMessages) throws IOException {
        if (offset < 0) {
            throw new IllegalArgumentException("Starting offset cannot be negative");
        }
        if (maxMessages <= 0 || maxMessages > MAX_FETCH_MESSAGES) {
            throw new IllegalArgumentException("limit must be between 1 and " + MAX_FETCH_MESSAGES);
        }
        PartitionMetadata metadata = metadataManager.requirePartition(topic, partition);
        String leader = requireLeader(topic, metadata);
        FetchResult result = leader.equals(localBrokerId)
                ? fetchLocal(topic, partition, offset, maxMessages)
                : forwardFetch(leader, topic, partition, offset, maxMessages);
        stats.recordConsumed(result.messages().size());
        return result;
    }

    /** Fetches from the local leader replica. */
    public FetchResult fetchLocal(String topic, int partition, long offset, int maxMessages) throws IOException {
        ReplicaManager.ReadResult read = replicaManager.readCommitted(new TopicPartition(topic, partition), offset, maxMessages);
        List<FetchedMessage> messages = new ArrayList<>(read.records().size());
        for (LogRecord record : read.records()) {
            messages.add(new FetchedMessage(topic, partition, record.offset(), record.key(), record.value(), record.timestamp()));
        }
        long next = messages.isEmpty() ? Math.max(offset, read.logStartOffset()) : messages.getLast().offset() + 1;
        return new FetchResult(topic, partition, List.copyOf(messages), read.highWatermark(),
                read.logStartOffset(), read.logEndOffset(), next);
    }

    private FetchResult forwardFetch(String leader, String topic, int partition, long offset, int maxMessages)
            throws IOException {
        ObjectNode request = client.request("FETCH")
                .put("topic", topic)
                .put("partition", partition)
                .put("offset", offset)
                .put("limit", maxMessages);
        JsonNode response = send(leader, request, topic, partition);
        List<FetchedMessage> messages = new ArrayList<>();
        for (JsonNode node : response.path("messages")) {
            messages.add(client.json().treeToValue(node, FetchedMessage.class));
        }
        return new FetchResult(topic, partition, List.copyOf(messages),
                response.path("highWatermark").asLong(),
                response.path("logStartOffset").asLong(),
                response.path("logEndOffset").asLong(),
                response.path("nextOffset").asLong());
    }

    /** Log start, high watermark and log end of a partition, as reported by its leader. */
    public ReplicaManager.PartitionOffsets offsets(String topic, int partition) throws IOException {
        PartitionMetadata metadata = metadataManager.requirePartition(topic, partition);
        String leader = requireLeader(topic, metadata);
        if (leader.equals(localBrokerId)) {
            return replicaManager.offsets(new TopicPartition(topic, partition));
        }
        ObjectNode request = client.request("PARTITION_OFFSETS").put("topic", topic).put("partition", partition);
        JsonNode response = send(leader, request, topic, partition);
        return new ReplicaManager.PartitionOffsets(
                response.path("logStartOffset").asLong(),
                response.path("highWatermark").asLong(),
                response.path("logEndOffset").asLong());
    }

    public FetchResult pollGroup(String groupId, String topic, int partition, int maxMessages) throws IOException {
        long committed = offsetManager.getCommittedOffset(groupId, topic, partition);
        return fetch(topic, partition, committed, maxMessages);
    }

    /** Commits the next offset to read. It may not exceed the partition's high watermark. */
    public void commitGroupOffset(String groupId, String topic, int partition, long nextOffset) throws IOException {
        if (nextOffset < 0) {
            throw new IllegalArgumentException("Offset cannot be negative");
        }
        long highWatermark = offsets(topic, partition).highWatermark();
        if (nextOffset > highWatermark) {
            throw new IllegalArgumentException(
                    "Cannot commit offset " + nextOffset + ". Maximum valid offset is " + highWatermark);
        }
        offsetManager.commitOffset(groupId, topic, partition, nextOffset);
    }

    private String requireLeader(String topic, PartitionMetadata metadata) {
        if (metadata.leader() == null) {
            throw new BrokerException(ErrorCode.LEADER_NOT_AVAILABLE,
                    topic + "-" + metadata.partition() + " has no available leader");
        }
        return metadata.leader();
    }

    private JsonNode send(String leader, ObjectNode request, String topic, int partition) throws IOException {
        try {
            return client.send(leader, request, 10_000);
        } catch (IOException e) {
            throw new BrokerException(ErrorCode.BROKER_NOT_AVAILABLE,
                    "Leader " + leader + " of " + topic + "-" + partition + " is unreachable: " + e.getMessage(),
                    Map.of("leader", leader));
        }
    }
}
