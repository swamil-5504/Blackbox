package org.blackbox.cluster;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;

/**
 * Replica placement and leadership of one partition.
 *
 * @param leader      current leader, or {@code null} when the partition is offline
 * @param leaderEpoch incremented on every leadership change
 * @param replicas    assigned replicas in preference order
 * @param isr         in-sync replicas; only these are eligible to become leader
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record PartitionMetadata(
        int partition,
        String leader,
        int leaderEpoch,
        List<String> replicas,
        List<String> isr
) {

    public PartitionMetadata {
        replicas = List.copyOf(replicas);
        isr = List.copyOf(isr);
    }

    public PartitionMetadata withLeadership(String newLeader, int newEpoch, List<String> newIsr) {
        return new PartitionMetadata(partition, newLeader, newEpoch, replicas, newIsr);
    }

    public PartitionMetadata withIsr(List<String> newIsr) {
        return new PartitionMetadata(partition, leader, leaderEpoch, replicas, newIsr);
    }

    @JsonIgnore
    public boolean isUnderReplicated() {
        return isr.size() < replicas.size();
    }
}
