package org.blackbox.cluster;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;

/**
 * @param topicId     unique ID, so a deleted and recreated topic never reuses old data
 * @param adoptedFrom broker whose pre-existing local data became this topic, or {@code null}
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record TopicMetadata(
        String name,
        String topicId,
        int replicationFactor,
        long createdAt,
        String adoptedFrom,
        List<PartitionMetadata> partitions
) {

    public TopicMetadata {
        partitions = List.copyOf(partitions);
    }

    public PartitionMetadata partition(int partition) {
        if (partition < 0 || partition >= partitions.size()) {
            return null;
        }
        return partitions.get(partition);
    }

    public TopicMetadata withPartition(PartitionMetadata updated) {
        List<PartitionMetadata> copy = new java.util.ArrayList<>(partitions);
        copy.set(updated.partition(), updated);
        return new TopicMetadata(name, topicId, replicationFactor, createdAt, adoptedFrom, copy);
    }
}
