package org.blackbox.cluster;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.Map;
import java.util.TreeMap;

/**
 * Versioned snapshot of topic, partition, leader and replica metadata.
 * Each controller change produces a snapshot with a higher version.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ClusterMetadata(
        long version,
        String controllerId,
        long updatedAt,
        Map<String, TopicMetadata> topics
) {

    public static final ClusterMetadata EMPTY = new ClusterMetadata(0, null, 0, Map.of());

    public ClusterMetadata {
        topics = topics == null ? Map.of() : Map.copyOf(new TreeMap<>(topics));
    }

    /**
     * Whether this snapshot should replace {@code other}: a higher version
     * wins; for equal versions written by different controllers the lower
     * controller ID wins, so all brokers converge on the same snapshot.
     */
    public boolean supersedes(ClusterMetadata other) {
        if (version != other.version) {
            return version > other.version;
        }
        if (controllerId == null || other.controllerId == null || controllerId.equals(other.controllerId)) {
            return false;
        }
        return controllerId.compareTo(other.controllerId) < 0;
    }

    public TopicMetadata topic(String name) {
        return topics.get(name);
    }

    public PartitionMetadata partition(String topic, int partition) {
        TopicMetadata metadata = topics.get(topic);
        return metadata == null ? null : metadata.partition(partition);
    }
}
