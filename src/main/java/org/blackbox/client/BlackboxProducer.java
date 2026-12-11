package org.blackbox.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;
import org.blackbox.producer.Partitioner;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Producer with leader discovery, retries and idempotence.
 *
 * <ul>
 *     <li><b>Partitioning</b> happens on the client with the configured
 *     {@link Partitioner}, so a retry always targets the same partition.</li>
 *     <li><b>Retries</b>: network failures and retriable broker errors
 *     (leader moved, no leader yet, not enough replicas, timeout) refresh
 *     metadata and retry with exponential backoff.</li>
 *     <li><b>Idempotence</b>: each record carries the producer ID and a
 *     per-partition sequence number. The leader drops a retry of a record it
 *     already wrote and returns the original offset, so retries do not
 *     create duplicates, including across leader failover.</li>
 *     <li><b>Ordering</b>: {@link #send} is synchronized and waits for the
 *     acknowledgement, i.e. one request in flight, so records from one
 *     producer are written in send order within a partition.</li>
 * </ul>
 *
 * If a record still fails after all retries, it is unknown whether it was
 * written; the producer then starts a new producer ID so later sequences do
 * not collide with it.
 */
public class BlackboxProducer {

    public record Options(String acks, String partitioner, int retries, long retryBackoffMs, boolean idempotent) {
        public static Options defaults() {
            return new Options("all", "key-hash", 10, 100, true);
        }
    }

    public record Result(String topic, int partition, long offset, boolean duplicate, int attempts) {
    }

    private final BlackboxClient client;
    private final Options options;
    private final Partitioner partitioner;
    private final Map<String, Long> sequences = new HashMap<>();
    private String producerId = UUID.randomUUID().toString();

    public BlackboxProducer(BlackboxClient client, Options options) {
        this.client = client;
        this.options = options;
        this.partitioner = Partitioner.byName(options.partitioner());
    }

    public String producerId() {
        return producerId;
    }

    public Result send(String topic, String key, String value) throws IOException {
        return send(topic, null, key, value);
    }

    /** Sends one record; {@code partition} may be null to use the partitioner. */
    public synchronized Result send(String topic, Integer partition, String key, String value) throws IOException {
        List<BlackboxClient.PartitionInfo> partitions = client.partitions(topic);
        int target = partition != null ? partition : partitioner.partition(topic, key, partitions.size());
        String sequenceKey = topic + "/" + target;
        long sequence = sequences.getOrDefault(sequenceKey, 0L);

        ObjectNode request = client.request("PUBLISH")
                .put("topic", topic)
                .put("partition", target)
                .put("value", value)
                .put("acks", options.acks());
        request.put("key", key);
        if (options.idempotent()) {
            request.put("producerId", producerId).put("sequence", sequence);
        }

        if ("0".equals(options.acks())) {
            String leader = partitions.get(target).leader();
            if (leader == null) {
                throw new BrokerException(ErrorCode.LEADER_NOT_AVAILABLE, topic + "-" + target + " has no leader");
            }
            client.sendNoResponse(leader, request);
            sequences.put(sequenceKey, sequence + 1);
            return new Result(topic, target, -1, false, 1);
        }

        Exception last = null;
        long backoff = options.retryBackoffMs();
        for (int attempt = 1; attempt <= options.retries() + 1; attempt++) {
            try {
                JsonNode response = client.sendToLeader(topic, target, request);
                sequences.put(sequenceKey, sequence + 1);
                return new Result(topic, response.path("partition").asInt(), response.path("offset").asLong(),
                        response.path("duplicate").asBoolean(), attempt);
            } catch (BrokerException e) {
                if (!e.code().retriable()) {
                    throw e;
                }
                last = e;
            } catch (IOException e) {
                last = e;
            }
            sleep(backoff);
            backoff = Math.min(backoff * 2, 2_000);
            try {
                client.refreshMetadata();
            } catch (IOException ignored) {
                // next attempt reports the failure
            }
        }
        // The outcome of the last record is unknown; start a fresh idempotent session.
        producerId = UUID.randomUUID().toString();
        sequences.clear();
        if (last instanceof IOException io) {
            throw io;
        }
        throw (BrokerException) last;
    }

    private static void sleep(long millis) throws IOException {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while retrying", e);
        }
    }
}
