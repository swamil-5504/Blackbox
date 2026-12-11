package org.blackbox.consumer;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Membership and partition assignments of one consumer group.
 * All methods are synchronized; the manager coordinates multi-step changes.
 */
public class ConsumerGroup {

    /** A live member and the times it joined and last showed liveness. */
    public record Member(String consumerId, long joinedAt, long lastHeartbeat) {
    }

    /** One completed rebalance. */
    public record Rebalance(
            int generation,
            long timestamp,
            String reason,
            Map<String, Map<String, List<Integer>>> assignments
    ) {
    }

    private static final int HISTORY_LIMIT = 20;

    private final String groupId;
    private final Map<String, Member> members = new LinkedHashMap<>();
    private final Map<String, Map<String, List<Integer>>> assignments = new LinkedHashMap<>();
    private final Deque<Rebalance> history = new ArrayDeque<>();
    private int generation;

    public ConsumerGroup(String groupId) {
        if (groupId == null || !groupId.matches("[a-zA-Z0-9._-]+")) {
            throw new IllegalArgumentException("Invalid group ID");
        }
        this.groupId = groupId;
    }

    public synchronized boolean addMember(String consumerId) {
        return addMember(consumerId, System.currentTimeMillis());
    }

    public synchronized boolean addMember(String consumerId, long now) {
        if (consumerId == null || !consumerId.matches("[a-zA-Z0-9._:-]{1,200}")) {
            throw new IllegalArgumentException("Invalid consumer ID");
        }
        if (members.containsKey(consumerId)) {
            touch(consumerId, now);
            return false;
        }
        members.put(consumerId, new Member(consumerId, now, now));
        return true;
    }

    public synchronized boolean removeMember(String consumerId) {
        boolean removed = members.remove(consumerId) != null;
        if (removed) {
            for (Map<String, List<Integer>> topicAssignments : assignments.values()) {
                topicAssignments.remove(consumerId);
            }
        }
        return removed;
    }

    /** Records liveness. Returns false if the consumer is not a member. */
    public synchronized boolean touch(String consumerId, long now) {
        Member member = members.get(consumerId);
        if (member == null) {
            return false;
        }
        members.put(consumerId, new Member(consumerId, member.joinedAt(), Math.max(now, member.lastHeartbeat())));
        return true;
    }

    public synchronized boolean isMember(String consumerId) {
        return members.containsKey(consumerId);
    }

    public synchronized List<String> getMembers() {
        return List.copyOf(members.keySet());
    }

    public synchronized List<Member> getMemberDetails() {
        return List.copyOf(members.values());
    }

    public String getGroupId() {
        return groupId;
    }

    public synchronized int getMemberCount() {
        return members.size();
    }

    public synchronized int getGeneration() {
        return generation;
    }

    synchronized void completeRebalance(String reason, long now) {
        generation++;
        Map<String, Map<String, List<Integer>>> copy = new LinkedHashMap<>();
        assignments.forEach((topic, byMember) -> copy.put(topic, Map.copyOf(byMember)));
        history.addLast(new Rebalance(generation, now, reason, Map.copyOf(copy)));
        while (history.size() > HISTORY_LIMIT) {
            history.removeFirst();
        }
    }

    public synchronized List<Rebalance> getRebalanceHistory() {
        return List.copyOf(history);
    }

    public synchronized void setAssignment(String topicName, Map<String, List<Integer>> topicAssignments) {
        if (topicName == null || !topicName.matches("[a-zA-Z0-9._-]+")) {
            throw new IllegalArgumentException("Invalid topic name");
        }
        if (topicAssignments == null) {
            throw new IllegalArgumentException("Assignments cannot be null");
        }
        Map<String, List<Integer>> copy = new LinkedHashMap<>();
        for (Map.Entry<String, List<Integer>> entry : topicAssignments.entrySet()) {
            if (!members.containsKey(entry.getKey())) {
                throw new IllegalArgumentException("Consumer is not a member: " + entry.getKey());
            }
            if (entry.getValue() == null) {
                throw new IllegalArgumentException("Partition list cannot be null");
            }
            copy.put(entry.getKey(), List.copyOf(entry.getValue()));
        }
        assignments.put(topicName, copy);
    }

    synchronized void removeAssignment(String topicName) {
        assignments.remove(topicName);
    }

    public synchronized Map<String, List<Integer>> getAssignment(String topicName) {
        Map<String, List<Integer>> topicAssignments = assignments.get(topicName);
        return topicAssignments == null ? Map.of() : Map.copyOf(topicAssignments);
    }

    public synchronized Map<String, Map<String, List<Integer>>> getAllAssignments() {
        Map<String, Map<String, List<Integer>>> copy = new LinkedHashMap<>();
        assignments.forEach((topic, byMember) -> copy.put(topic, Map.copyOf(byMember)));
        return copy;
    }
}
