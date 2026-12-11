package org.blackbox.broker;

import org.blackbox.consumer.ConsumerGroup;
import org.blackbox.events.EventLog;
import org.blackbox.metrics.BrokerStats;
import org.blackbox.replication.ReplicaManager;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Everything one broker knows locally: its counters, the replicas it hosts
 * (including follower progress for partitions it leads), the consumer groups
 * it coordinates and its recent events. Exchanged between brokers so that any
 * broker's management API can present a cluster-wide view.
 */
public record BrokerStatusReport(
        String brokerId,
        long timestamp,
        long startedAt,
        boolean controller,
        String controllerId,
        long metadataVersion,
        BrokerStats.Totals totals,
        List<BrokerStats.Point> history,
        List<ReplicaManager.ReplicaStatus> replicas,
        List<GroupReport> groups,
        List<EventLog.ClusterEvent> events
) {

    public record GroupReport(
            String groupId,
            String coordinator,
            int generation,
            long sessionTimeoutMs,
            List<ConsumerGroup.Member> members,
            Set<String> topics,
            Map<String, Map<String, List<Integer>>> assignments,
            Map<String, Map<Integer, Long>> committedOffsets,
            List<ConsumerGroup.Rebalance> rebalances
    ) {
    }
}
