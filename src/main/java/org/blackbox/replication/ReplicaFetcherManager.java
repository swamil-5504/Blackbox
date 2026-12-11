package org.blackbox.replication;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.blackbox.cluster.InterBrokerClient;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;
import org.blackbox.storage.LogRecord;
import org.blackbox.storage.PartitionLog;
import org.blackbox.topic.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Runs one fetcher thread per peer broker. Each thread replicates every
 * partition for which that peer is the leader and this broker a follower:
 * it first performs epoch-based truncation where needed, then issues
 * long-polling {@code REPLICA_FETCH} requests starting at the local log end.
 */
public class ReplicaFetcherManager implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ReplicaFetcherManager.class);

    private final String localBrokerId;
    private final Set<String> peers;
    private final ReplicaManager replicaManager;
    private final InterBrokerClient client;
    private final long maxWaitMs;
    private final int maxBytes;
    private final ObjectMapper json = new ObjectMapper();
    private final List<Thread> threads = new ArrayList<>();
    private volatile boolean running;

    public ReplicaFetcherManager(
            String localBrokerId,
            Set<String> peers,
            ReplicaManager replicaManager,
            InterBrokerClient client,
            long maxWaitMs,
            int maxBytes
    ) {
        this.localBrokerId = localBrokerId;
        this.peers = Set.copyOf(peers);
        this.replicaManager = replicaManager;
        this.client = client;
        this.maxWaitMs = maxWaitMs;
        this.maxBytes = maxBytes;
    }

    public synchronized void start() {
        running = true;
        for (String peer : peers) {
            if (peer.equals(localBrokerId)) {
                continue;
            }
            threads.add(Thread.ofPlatform()
                    .name("replica-fetcher-" + localBrokerId + "-from-" + peer)
                    .daemon(true)
                    .start(() -> run(peer)));
        }
    }

    private void run(String leaderId) {
        long backoff = 0;
        while (running) {
            try {
                if (backoff > 0) {
                    Thread.sleep(backoff);
                }
                backoff = fetchOnce(leaderId) ? 0 : 100;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (IOException e) {
                log.debug("Replica fetch from {} failed: {}", leaderId, e.getMessage());
                backoff = 500;
            } catch (BrokerException e) {
                log.debug("Replica fetch from {} rejected: {} {}", leaderId, e.code(), e.getMessage());
                backoff = 250;
            } catch (RuntimeException e) {
                if (running) {
                    log.error("Replica fetcher for {} failed", leaderId, e);
                }
                backoff = 1_000;
            }
        }
    }

    /**
     * Performs one truncation/fetch round against a leader.
     *
     * @return false if there was nothing to fetch (caller backs off briefly)
     */
    boolean fetchOnce(String leaderId) throws IOException {
        List<ReplicaManager.FollowerTarget> targets = replicaManager.followerTargets(leaderId);
        if (targets.isEmpty()) {
            return false;
        }
        boolean truncated = false;
        for (ReplicaManager.FollowerTarget target : targets) {
            if (target.needsTruncation()) {
                truncate(leaderId, target);
                truncated = true;
            }
        }
        if (truncated) {
            targets = replicaManager.followerTargets(leaderId);
        }

        ObjectNode request = client.request("REPLICA_FETCH")
                .put("maxWaitMs", maxWaitMs)
                .put("maxBytes", maxBytes);
        ArrayNode partitions = request.putArray("partitions");
        Map<TopicPartition, Integer> epochs = new HashMap<>();
        for (ReplicaManager.FollowerTarget target : targets) {
            if (target.needsTruncation()) {
                continue;
            }
            partitions.addObject()
                    .put("topic", target.tp().topic())
                    .put("partition", target.tp().partition())
                    .put("leaderEpoch", target.leaderEpoch())
                    .put("fetchOffset", target.fetchOffset());
            epochs.put(target.tp(), target.leaderEpoch());
        }
        if (epochs.isEmpty()) {
            return false;
        }

        JsonNode response = client.send(leaderId, request, (int) maxWaitMs + 10_000);
        for (JsonNode node : response.path("partitions")) {
            TopicPartition tp = new TopicPartition(node.path("topic").asText(), node.path("partition").asInt());
            Integer epoch = epochs.get(tp);
            if (epoch == null) {
                continue;
            }
            List<LogRecord> records = new ArrayList<>();
            for (JsonNode record : node.path("records")) {
                records.add(json.treeToValue(record, LogRecord.class));
            }
            String error = node.path("error").isNull() ? null : node.path("error").asText(null);
            replicaManager.applyFetchResponse(tp, epoch, new ReplicaManager.FetchResponsePartition(
                    tp.topic(), tp.partition(),
                    error == null ? null : ErrorCode.valueOf(error),
                    node.path("errorMessage").asText(null),
                    records,
                    node.path("highWatermark").asLong(-1),
                    node.path("logEndOffset").asLong(-1),
                    node.path("logStartOffset").asLong(-1)
            ));
        }
        return true;
    }

    private void truncate(String leaderId, ReplicaManager.FollowerTarget target) throws IOException {
        if (target.latestEpoch() < 0) {
            replicaManager.skipTruncation(target.tp(), target.leaderEpoch());
            return;
        }
        ObjectNode request = client.request("EPOCH_END_OFFSET")
                .put("topic", target.tp().topic())
                .put("partition", target.tp().partition())
                .put("leaderEpoch", target.leaderEpoch())
                .put("requestedEpoch", target.latestEpoch());
        JsonNode response = client.send(leaderId, request, 5_000);
        replicaManager.truncateToLeader(target.tp(), target.leaderEpoch(),
                new PartitionLog.EpochEndOffset(response.path("epoch").asInt(-1), response.path("endOffset").asLong(-1)));
    }

    @Override
    public synchronized void close() {
        running = false;
        for (Thread thread : threads) {
            thread.interrupt();
        }
        threads.clear();
    }
}
