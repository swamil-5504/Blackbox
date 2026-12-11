package org.blackbox.consumer;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.blackbox.events.EventLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.LongSupplier;
import java.util.function.ToIntFunction;

/**
 * Coordinates consumer groups on this broker: membership, subscriptions,
 * liveness and partition assignment.
 *
 * <p>Members prove liveness with {@code HEARTBEAT} (fetches and assignment
 * queries count too). A member that has not shown liveness for the session
 * timeout is removed by {@link #expireInactiveMembers()} and the group is
 * rebalanced. Every rebalance increments the group generation.</p>
 *
 * <p>Group IDs and subscriptions are persisted so groups survive a restart;
 * members are not, and must rejoin.</p>
 *
 * <p>All state changes happen under the manager lock, so membership changes,
 * expiry and rebalancing never interleave.</p>
 */
public class ConsumerGroupManager {

    private static final Logger log = LoggerFactory.getLogger(ConsumerGroupManager.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    public record HeartbeatResult(String groupId, String consumerId, int generation) {
    }

    public record GroupSnapshot(
            String groupId,
            int generation,
            List<ConsumerGroup.Member> members,
            Set<String> topics,
            Map<String, Map<String, List<Integer>>> assignments,
            List<ConsumerGroup.Rebalance> history
    ) {
    }

    public static class UnknownMemberException extends IllegalArgumentException {
        public UnknownMemberException(String message) {
            super(message);
        }
    }

    private final Map<String, ConsumerGroup> groups = new TreeMap<>();
    private final Map<String, Set<String>> subscriptions = new TreeMap<>();
    private final ToIntFunction<String> partitionCounts;
    private final PartitionAssignor assignor = new PartitionAssignor();
    private final LongSupplier clock;
    private final long sessionTimeoutMs;
    private final Path stateFile;
    private final EventLog events;

    /**
     * @param partitionCounts returns the partition count of a topic, throwing
     *                        {@link IllegalArgumentException} for unknown topics
     * @param stateFile       where group definitions are persisted, or null
     */
    public ConsumerGroupManager(
            ToIntFunction<String> partitionCounts,
            long sessionTimeoutMs,
            LongSupplier clock,
            Path stateFile,
            EventLog events
    ) {
        if (sessionTimeoutMs <= 0) {
            throw new IllegalArgumentException("Session timeout must be positive");
        }
        this.partitionCounts = partitionCounts;
        this.sessionTimeoutMs = sessionTimeoutMs;
        this.clock = clock;
        this.stateFile = stateFile;
        this.events = events;
        loadState();
    }

    public long sessionTimeoutMs() {
        return sessionTimeoutMs;
    }

    // ------------------------------------------------------------------ groups

    public synchronized ConsumerGroup createGroup(String groupId) {
        if (groups.containsKey(groupId)) {
            throw new IllegalArgumentException("Consumer group already exists: " + groupId);
        }
        ConsumerGroup group = new ConsumerGroup(groupId);
        groups.put(groupId, group);
        subscriptions.put(groupId, new LinkedHashSet<>());
        persist();
        record(EventLog.Severity.INFO, "GROUP_CREATED", "Consumer group " + groupId + " created");
        return group;
    }

    public synchronized ConsumerGroup getGroup(String groupId) {
        ConsumerGroup group = groups.get(groupId);
        if (group == null) {
            throw new IllegalArgumentException("Consumer group does not exist: " + groupId);
        }
        return group;
    }

    public synchronized boolean deleteGroup(String groupId) {
        ConsumerGroup group = getGroup(groupId);
        if (group.getMemberCount() > 0) {
            throw new IllegalStateException("Cannot delete group " + groupId + " while it has active members");
        }
        groups.remove(groupId);
        subscriptions.remove(groupId);
        persist();
        return true;
    }

    public synchronized Set<String> listGroups() {
        return Set.copyOf(groups.keySet());
    }

    // ------------------------------------------------------------------ membership

    /** Adds a member (or refreshes an existing one) and returns the current generation. */
    public synchronized int registerConsumer(String groupId, String consumerId) {
        ConsumerGroup group = getGroup(groupId);
        if (group.addMember(consumerId, clock.getAsLong())) {
            rebalance(groupId, consumerId + " joined");
        }
        return group.getGeneration();
    }

    public synchronized void removeConsumer(String groupId, String consumerId) {
        ConsumerGroup group = getGroup(groupId);
        if (group.removeMember(consumerId)) {
            rebalance(groupId, consumerId + " left");
        }
    }

    public synchronized HeartbeatResult heartbeat(String groupId, String consumerId) {
        ConsumerGroup group = getGroup(groupId);
        if (!group.touch(consumerId, clock.getAsLong())) {
            throw new UnknownMemberException(
                    "Consumer " + consumerId + " is not a member of group " + groupId + "; rejoin the group"
            );
        }
        return new HeartbeatResult(groupId, consumerId, group.getGeneration());
    }

    public synchronized void subscribeTopic(String groupId, String topicName) {
        getGroup(groupId);
        partitionCounts.applyAsInt(topicName); // validates the topic exists
        if (subscriptions.get(groupId).add(topicName)) {
            persist();
        }
        rebalance(groupId, "subscribed to " + topicName);
    }

    public synchronized void unsubscribeTopic(String groupId, String topicName) {
        ConsumerGroup group = getGroup(groupId);
        if (subscriptions.get(groupId).remove(topicName)) {
            group.removeAssignment(topicName);
            persist();
            rebalance(groupId, "unsubscribed from " + topicName);
        }
    }

    public synchronized Set<String> subscriptions(String groupId) {
        getGroup(groupId);
        return Set.copyOf(subscriptions.get(groupId));
    }

    /** Removes subscriptions to a deleted topic and rebalances affected groups. */
    public synchronized void onTopicDeleted(String topicName) {
        for (Map.Entry<String, Set<String>> entry : subscriptions.entrySet()) {
            if (entry.getValue().remove(topicName)) {
                groups.get(entry.getKey()).removeAssignment(topicName);
                rebalance(entry.getKey(), "topic " + topicName + " deleted");
            }
        }
        persist();
    }

    /**
     * Returns the partitions of {@code topic} assigned to the member, recording liveness.
     *
     * @throws UnknownMemberException   if the consumer is not a member
     * @throws IllegalArgumentException if the group is not subscribed to the topic
     */
    public synchronized List<Integer> assignedPartitions(String groupId, String consumerId, String topic) {
        ConsumerGroup group = getGroup(groupId);
        if (!group.touch(consumerId, clock.getAsLong())) {
            throw new UnknownMemberException("Consumer is not a member of this group: " + consumerId);
        }
        if (!subscriptions.get(groupId).contains(topic)) {
            throw new IllegalArgumentException("Consumer group is not subscribed to topic: " + topic);
        }
        return group.getAssignment(topic).getOrDefault(consumerId, List.of());
    }

    /** Validates that the member currently owns the partition. */
    public synchronized void validateOwnership(String groupId, String consumerId, String topic, int partition) {
        if (!assignedPartitions(groupId, consumerId, topic).contains(partition)) {
            throw new IllegalArgumentException(
                    "Consumer " + consumerId + " is not assigned partition " + partition
            );
        }
    }

    /**
     * Removes members whose last liveness signal is older than the session
     * timeout and rebalances their groups.
     *
     * @return removed members as {@code groupId/consumerId}
     */
    public synchronized List<String> expireInactiveMembers() {
        long now = clock.getAsLong();
        List<String> expired = new ArrayList<>();
        for (ConsumerGroup group : groups.values()) {
            List<String> removed = new ArrayList<>();
            for (ConsumerGroup.Member member : group.getMemberDetails()) {
                if (now - member.lastHeartbeat() > sessionTimeoutMs) {
                    group.removeMember(member.consumerId());
                    removed.add(member.consumerId());
                    expired.add(group.getGroupId() + "/" + member.consumerId());
                    record(EventLog.Severity.WARN, "CONSUMER_EXPIRED",
                            "Consumer " + member.consumerId() + " in group " + group.getGroupId()
                                    + " missed heartbeats for " + (now - member.lastHeartbeat()) + " ms and was removed");
                }
            }
            if (!removed.isEmpty()) {
                rebalance(group.getGroupId(), "session timeout of " + String.join(", ", removed));
            }
        }
        return expired;
    }

    // ------------------------------------------------------------------ inspection

    public synchronized GroupSnapshot snapshot(String groupId) {
        ConsumerGroup group = getGroup(groupId);
        return new GroupSnapshot(
                groupId,
                group.getGeneration(),
                group.getMemberDetails(),
                Set.copyOf(new TreeSet<>(subscriptions.get(groupId))),
                group.getAllAssignments(),
                group.getRebalanceHistory()
        );
    }

    public synchronized List<GroupSnapshot> snapshots() {
        List<GroupSnapshot> result = new ArrayList<>();
        for (String groupId : groups.keySet()) {
            result.add(snapshot(groupId));
        }
        return result;
    }

    // ------------------------------------------------------------------ internals

    private void rebalance(String groupId, String reason) {
        ConsumerGroup group = getGroup(groupId);
        Set<String> topics = subscriptions.get(groupId);
        for (String topicName : List.copyOf(topics)) {
            int partitionCount;
            try {
                partitionCount = partitionCounts.applyAsInt(topicName);
            } catch (IllegalArgumentException e) {
                topics.remove(topicName);
                group.removeAssignment(topicName);
                persist();
                continue;
            }
            group.setAssignment(topicName, assignor.assign(group, partitionCount));
        }
        group.completeRebalance(reason, clock.getAsLong());
        record(EventLog.Severity.INFO, "REBALANCE",
                "Group " + groupId + " rebalanced to generation " + group.getGeneration()
                        + " (" + reason + "): " + group.getAllAssignments());
    }

    private void record(EventLog.Severity severity, String type, String message) {
        if (events != null) {
            events.record(severity, EventLog.Category.CONSUMER, type, message);
        } else {
            log.info("[{}] {}", type, message);
        }
    }

    private void loadState() {
        if (stateFile == null || !Files.exists(stateFile)) {
            return;
        }
        try {
            Map<String, List<String>> stored = JSON.readValue(stateFile.toFile(), new TypeReference<>() {
            });
            stored.forEach((groupId, topics) -> {
                groups.put(groupId, new ConsumerGroup(groupId));
                subscriptions.put(groupId, new LinkedHashSet<>(topics));
            });
            log.info("Restored {} consumer group definition(s)", stored.size());
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read consumer group state " + stateFile, e);
        }
    }

    private void persist() {
        if (stateFile == null) {
            return;
        }
        Map<String, List<String>> stored = new TreeMap<>();
        subscriptions.forEach((groupId, topics) -> stored.put(groupId, List.copyOf(topics)));
        try {
            Files.createDirectories(stateFile.getParent());
            Path temp = stateFile.resolveSibling(stateFile.getFileName() + ".tmp");
            JSON.writerWithDefaultPrettyPrinter().writeValue(temp.toFile(), stored);
            Files.move(temp, stateFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot persist consumer group state", e);
        }
    }
}
