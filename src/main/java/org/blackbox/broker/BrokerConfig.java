package org.blackbox.broker;

import org.blackbox.cluster.ClusterConfig;
import org.blackbox.storage.LogConfig;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Settings of one broker process. Values come from the cluster properties
 * file and can be overridden with {@code -Dblackbox.<key>=value}.
 */
public record BrokerConfig(
        String brokerId,
        ClusterConfig cluster,
        Path dataDirectory,
        Path offsetDirectory,
        LogConfig log,
        long retentionCheckIntervalMs,
        long heartbeatIntervalMs,
        long brokerSessionTimeoutMs,
        long consumerSessionTimeoutMs,
        long replicaFetchMaxWaitMs,
        int replicaFetchMaxBytes,
        long replicaLagTimeMaxMs,
        int minInsyncReplicas,
        int defaultReplicationFactor,
        int defaultPartitions,
        long produceTimeoutMs,
        int defaultAcks,
        String partitioner,
        boolean uncleanLeaderElection,
        boolean requireQuorumForWrites,
        long controllerIntervalMs,
        String httpCorsOrigin
) {

    public static BrokerConfig from(String brokerId, ClusterConfig cluster, Path dataDirectory, Path offsetDirectory) {
        cluster.getBroker(brokerId);
        LogConfig log = new LogConfig(
                intSetting(cluster, "log.segment.bytes", 1024 * 1024),
                intSetting(cluster, "log.index.interval.bytes", 4096),
                intSetting(cluster, "log.max.record.bytes", 1024 * 1024),
                longSetting(cluster, "log.retention.ms", 7L * 24 * 60 * 60 * 1000),
                longSetting(cluster, "log.retention.bytes", -1),
                Boolean.parseBoolean(cluster.setting("log.fsync.on.append", "false"))
        );
        int brokers = cluster.getBrokers().size();
        BrokerConfig config = new BrokerConfig(
                brokerId,
                cluster,
                dataDirectory,
                offsetDirectory,
                log,
                longSetting(cluster, "log.retention.check.interval.ms", 60_000),
                longSetting(cluster, "broker.heartbeat.interval.ms", 2_000),
                longSetting(cluster, "broker.session.timeout.ms", 6_000),
                longSetting(cluster, "consumer.session.timeout.ms", 10_000),
                longSetting(cluster, "replica.fetch.max.wait.ms", 500),
                intSetting(cluster, "replica.fetch.max.bytes", 1024 * 1024),
                longSetting(cluster, "replica.lag.time.max.ms", 10_000),
                intSetting(cluster, "min.insync.replicas", Math.min(2, brokers)),
                intSetting(cluster, "default.replication.factor", Math.min(3, brokers)),
                intSetting(cluster, "default.partitions", 3),
                longSetting(cluster, "produce.timeout.ms", 5_000),
                parseAcks(cluster.setting("default.acks", "1")),
                cluster.setting("producer.partitioner", "key-hash"),
                Boolean.parseBoolean(cluster.setting("unclean.leader.election", "false")),
                Boolean.parseBoolean(cluster.setting("replication.require.quorum.for.writes", "true")),
                longSetting(cluster, "controller.interval.ms", 1_000),
                cluster.setting("http.cors.allowed.origin", "*")
        );
        config.validate();
        return config;
    }

    private void validate() {
        if (heartbeatIntervalMs <= 0 || brokerSessionTimeoutMs < heartbeatIntervalMs) {
            throw new IllegalArgumentException("broker.session.timeout.ms must be at least the heartbeat interval");
        }
        if (minInsyncReplicas < 1) {
            throw new IllegalArgumentException("min.insync.replicas must be at least 1");
        }
        if (defaultReplicationFactor < 1 || defaultPartitions < 1) {
            throw new IllegalArgumentException("Default replication factor and partitions must be positive");
        }
        if (!partitioner.equals("key-hash") && !partitioner.equals("round-robin")) {
            throw new IllegalArgumentException("producer.partitioner must be key-hash or round-robin");
        }
    }

    /** Parses {@code 0}, {@code 1}, {@code all} or {@code -1}; returns -1 for "all". */
    public static int parseAcks(String value) {
        return switch (value.trim().toLowerCase()) {
            case "0" -> 0;
            case "1" -> 1;
            case "all", "-1" -> -1;
            default -> throw new IllegalArgumentException("acks must be 0, 1 or all");
        };
    }

    public ClusterConfig.BrokerAddress address() {
        return cluster.getBroker(brokerId);
    }

    /** Non-sensitive effective configuration, for the management API. */
    public Map<String, Object> describe() {
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("log.segment.bytes", log.segmentBytes());
        values.put("log.index.interval.bytes", log.indexIntervalBytes());
        values.put("log.max.record.bytes", log.maxRecordBytes());
        values.put("log.retention.ms", log.retentionMs());
        values.put("log.retention.bytes", log.retentionBytes());
        values.put("log.fsync.on.append", log.fsyncOnAppend());
        values.put("log.retention.check.interval.ms", retentionCheckIntervalMs);
        values.put("broker.heartbeat.interval.ms", heartbeatIntervalMs);
        values.put("broker.session.timeout.ms", brokerSessionTimeoutMs);
        values.put("consumer.session.timeout.ms", consumerSessionTimeoutMs);
        values.put("replica.fetch.max.wait.ms", replicaFetchMaxWaitMs);
        values.put("replica.fetch.max.bytes", replicaFetchMaxBytes);
        values.put("replica.lag.time.max.ms", replicaLagTimeMaxMs);
        values.put("min.insync.replicas", minInsyncReplicas);
        values.put("default.replication.factor", defaultReplicationFactor);
        values.put("default.partitions", defaultPartitions);
        values.put("produce.timeout.ms", produceTimeoutMs);
        values.put("default.acks", defaultAcks == -1 ? "all" : String.valueOf(defaultAcks));
        values.put("producer.partitioner", partitioner);
        values.put("unclean.leader.election", uncleanLeaderElection);
        values.put("replication.require.quorum.for.writes", requireQuorumForWrites);
        values.put("controller.interval.ms", controllerIntervalMs);
        return values;
    }

    private static int intSetting(ClusterConfig cluster, String key, int defaultValue) {
        try {
            return Integer.parseInt(cluster.setting(key, String.valueOf(defaultValue)));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid integer for " + key, e);
        }
    }

    private static long longSetting(ClusterConfig cluster, String key, long defaultValue) {
        try {
            return Long.parseLong(cluster.setting(key, String.valueOf(defaultValue)));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid number for " + key, e);
        }
    }
}
