package org.blackbox.cluster;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;
import org.blackbox.events.EventLog;
import org.blackbox.topic.TopicManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Cluster controller: assigns replicas, elects partition leaders, commits ISR
 * changes and publishes versioned metadata.
 *
 * <h2>Who is controller</h2>
 * Every broker runs this class, but only one acts: the broker with the lowest
 * ID among the brokers it currently sees ALIVE, and only while it sees a strict
 * majority of the configured brokers (itself included). A broker in a minority
 * partition therefore never elects leaders or changes ISRs.
 *
 * <h2>Guarantees and limits</h2>
 * This is not a consensus protocol. Liveness comes from heartbeats, which are
 * not linearizable: with asymmetric network failures two brokers can briefly
 * both believe they are controller. Conflicting snapshots are resolved
 * deterministically ({@link ClusterMetadata#supersedes}), and data safety for
 * {@code acks=all} rests on leader epochs, the ISR and the high watermark
 * rather than on controller uniqueness.
 */
public class ClusterController implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ClusterController.class);
    private static final long REQUEST_RETRY_DEADLINE_MS = 8_000;

    private final String localBrokerId;
    private final ClusterConfig clusterConfig;
    private final BrokerRegistry registry;
    private final MetadataManager metadataManager;
    private final InterBrokerClient client;
    private final EventLog events;
    private final boolean uncleanLeaderElection;
    private final long intervalMs;
    private final ObjectMapper json = new ObjectMapper();
    private final ScheduledExecutorService scheduler;
    private final ExecutorService broadcaster;
    private final Map<String, Long> pushedVersions = new ConcurrentHashMap<>();
    private volatile boolean active;
    private volatile String lastKnownController;

    public ClusterController(
            String localBrokerId,
            ClusterConfig clusterConfig,
            BrokerRegistry registry,
            MetadataManager metadataManager,
            InterBrokerClient client,
            EventLog events,
            boolean uncleanLeaderElection,
            long intervalMs
    ) {
        this.localBrokerId = localBrokerId;
        this.clusterConfig = clusterConfig;
        this.registry = registry;
        this.metadataManager = metadataManager;
        this.client = client;
        this.events = events;
        this.uncleanLeaderElection = uncleanLeaderElection;
        this.intervalMs = intervalMs;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().name("controller-" + localBrokerId).daemon(true).factory());
        this.broadcaster = Executors.newFixedThreadPool(2,
                Thread.ofPlatform().name("metadata-push-" + localBrokerId + "-", 0).daemon(true).factory());
    }

    public void start() {
        scheduler.scheduleWithFixedDelay(this::safeTick, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    // ------------------------------------------------------------------ controller identity

    /** Controller according to this broker's view, or {@code null} if it cannot see a majority. */
    public String currentControllerId() {
        Set<String> alive = new TreeSet<>(registry.aliveBrokers());
        alive.retainAll(clusterConfig.getBrokers().keySet());
        if (alive.size() < clusterConfig.quorumSize()) {
            return null;
        }
        return alive.iterator().next();
    }

    public boolean isActive() {
        return active;
    }

    /** Whether this broker sees a majority of the configured brokers. */
    public boolean hasQuorum() {
        Set<String> alive = new TreeSet<>(registry.aliveBrokers());
        alive.retainAll(clusterConfig.getBrokers().keySet());
        return alive.size() >= clusterConfig.quorumSize();
    }

    private void safeTick() {
        try {
            tick();
        } catch (RuntimeException e) {
            log.error("Controller tick failed", e);
        }
    }

    /** One controller round: (re)activation check, leader elections, metadata propagation. */
    public synchronized void tick() {
        String controller = currentControllerId();
        if (!Objects.equals(controller, lastKnownController)) {
            if (controller == null) {
                events.warn(EventLog.Category.CONTROLLER, "CONTROLLER_UNAVAILABLE",
                        "No controller: fewer than " + clusterConfig.quorumSize() + " brokers reachable from "
                                + localBrokerId);
            } else if (!controller.equals(localBrokerId)) {
                log.info("Controller is {}", controller);
            }
            lastKnownController = controller;
        }
        boolean shouldBeActive = localBrokerId.equals(controller);
        if (shouldBeActive && !active) {
            activate();
        } else if (!shouldBeActive && active) {
            active = false;
            events.warn(EventLog.Category.CONTROLLER, "CONTROLLER_RESIGNED",
                    localBrokerId + " is no longer controller");
        }
        if (active) {
            reconcile();
            pushToLaggingPeers();
        }
    }

    private void activate() {
        // Adopt the newest metadata any reachable broker has before acting on it.
        for (String peer : registry.aliveBrokers()) {
            if (peer.equals(localBrokerId)) {
                continue;
            }
            try {
                metadataManager.apply(client.getTopicMetadata(peer), peer);
            } catch (Exception e) {
                log.warn("Could not read metadata from {} while becoming controller: {}", peer, e.getMessage());
            }
        }
        active = true;
        pushedVersions.clear();
        events.info(EventLog.Category.CONTROLLER, "CONTROLLER_ELECTED",
                localBrokerId + " became controller (metadata version " + metadataManager.version() + ")");
    }

    // ------------------------------------------------------------------ reconciliation

    /** Removes unavailable brokers from ISRs and elects leaders for partitions whose leader is gone. */
    private void reconcile() {
        ClusterMetadata current = metadataManager.current();
        Set<String> alive = registry.aliveBrokers();
        Map<String, TopicMetadata> topics = new TreeMap<>(current.topics());
        boolean changed = false;

        for (TopicMetadata topic : current.topics().values()) {
            TopicMetadata updated = topic;
            for (PartitionMetadata partition : topic.partitions()) {
                PartitionMetadata next = electIfNeeded(topic.name(), partition, alive);
                if (!next.equals(partition)) {
                    updated = updated.withPartition(next);
                }
            }
            if (updated != topic) {
                topics.put(topic.name(), updated);
                changed = true;
            }
        }
        if (changed) {
            commit(topics);
        }
    }

    private PartitionMetadata electIfNeeded(String topic, PartitionMetadata partition, Set<String> alive) {
        List<String> aliveIsr = partition.isr().stream().filter(alive::contains).toList();
        // Keep the last ISR when every member is down so the most up-to-date replica can return as leader.
        List<String> isr = aliveIsr.isEmpty() ? partition.isr() : aliveIsr;
        String leader = partition.leader();
        int epoch = partition.leaderEpoch();

        if (leader == null || !alive.contains(leader)) {
            String candidate = partition.replicas().stream()
                    .filter(isr::contains)
                    .filter(alive::contains)
                    .findFirst()
                    .orElse(null);
            if (candidate == null && uncleanLeaderElection) {
                candidate = partition.replicas().stream().filter(alive::contains).findFirst().orElse(null);
                if (candidate != null) {
                    isr = List.of(candidate);
                    events.warn(EventLog.Category.CONTROLLER, "UNCLEAN_LEADER_ELECTION",
                            "Unclean election of " + candidate + " for " + topic + "-" + partition.partition()
                                    + ": committed data may be lost");
                }
            }
            if (!Objects.equals(candidate, leader)) {
                epoch++;
                if (candidate != null) {
                    events.info(EventLog.Category.CONTROLLER, "LEADER_ELECTED",
                            "Elected " + candidate + " as leader of " + topic + "-" + partition.partition()
                                    + " at epoch " + epoch + (leader == null ? "" : " (previous leader " + leader + " unavailable)"));
                } else if (leader != null) {
                    events.error(EventLog.Category.CONTROLLER, "PARTITION_OFFLINE",
                            topic + "-" + partition.partition() + " has no available in-sync replica; partition is offline");
                }
            }
            leader = candidate;
        }
        if (leader != null && !isr.contains(leader)) {
            List<String> withLeader = new ArrayList<>(isr);
            withLeader.addFirst(leader);
            isr = withLeader;
        }
        if (!isr.equals(partition.isr()) && Objects.equals(leader, partition.leader())) {
            events.warn(EventLog.Category.REPLICATION, "ISR_SHRINK",
                    topic + "-" + partition.partition() + " ISR " + partition.isr() + " -> " + isr
                            + " (unavailable brokers removed)");
        }
        return new PartitionMetadata(partition.partition(), leader, epoch, partition.replicas(), isr);
    }

    private void commit(Map<String, TopicMetadata> topics) {
        commit(topics, false);
    }

    /**
     * Publishes a new metadata version. With {@code awaitPeers}, waits (bounded)
     * until every live broker has applied it, so topic changes are usable
     * cluster-wide as soon as the request returns.
     */
    private void commit(Map<String, TopicMetadata> topics, boolean awaitPeers) {
        ClusterMetadata current = metadataManager.current();
        ClusterMetadata next = new ClusterMetadata(
                current.version() + 1, localBrokerId, System.currentTimeMillis(), topics);
        if (!metadataManager.apply(next, "controller")) {
            throw new BrokerException(ErrorCode.INTERNAL_ERROR, "Metadata version conflict; retry");
        }
        List<java.util.concurrent.Future<?>> pushes = broadcast(next);
        if (awaitPeers) {
            long deadline = System.currentTimeMillis() + 3_000;
            for (java.util.concurrent.Future<?> push : pushes) {
                try {
                    push.get(Math.max(1, deadline - System.currentTimeMillis()), TimeUnit.MILLISECONDS);
                } catch (Exception e) {
                    log.warn("Metadata version {} not confirmed by every broker in time: {}", next.version(), e.toString());
                }
            }
        }
    }

    private List<java.util.concurrent.Future<?>> broadcast(ClusterMetadata metadata) {
        List<java.util.concurrent.Future<?>> pushes = new ArrayList<>();
        for (String peer : registry.aliveBrokers()) {
            if (!peer.equals(localBrokerId)) {
                pushes.add(push(peer, metadata));
            }
        }
        return pushes;
    }

    private void pushToLaggingPeers() {
        ClusterMetadata current = metadataManager.current();
        for (String peer : registry.aliveBrokers()) {
            if (peer.equals(localBrokerId)) {
                continue;
            }
            BrokerRegistry.BrokerHealth health = registry.getHealth(peer);
            long pushed = pushedVersions.getOrDefault(peer, -1L);
            if (health != null && health.metadataVersion() < current.version() && pushed < current.version()) {
                push(peer, current);
            }
        }
    }

    private java.util.concurrent.Future<?> push(String peer, ClusterMetadata metadata) {
        pushedVersions.put(peer, metadata.version());
        return broadcaster.submit(() -> {
            try {
                ObjectNode request = client.request("UPDATE_METADATA");
                request.set("metadata", json.valueToTree(metadata));
                client.send(peer, request, 3_000);
            } catch (Exception e) {
                pushedVersions.remove(peer);
                log.debug("Metadata push to {} failed: {}", peer, e.getMessage());
            }
        });
    }

    // ------------------------------------------------------------------ requests

    /**
     * Sends a controller request to the current controller (locally or over
     * the network), retrying while the controller is moving or unreachable.
     */
    public JsonNode submit(String operation, ObjectNode payload) {
        long deadline = System.currentTimeMillis() + REQUEST_RETRY_DEADLINE_MS;
        BrokerException lastError = null;
        while (System.currentTimeMillis() < deadline) {
            String controller = currentControllerId();
            try {
                if (controller == null) {
                    lastError = new BrokerException(ErrorCode.CONTROLLER_NOT_AVAILABLE,
                            "No controller available: fewer than " + clusterConfig.quorumSize()
                                    + " of " + clusterConfig.getBrokers().size() + " brokers are reachable");
                } else if (controller.equals(localBrokerId)) {
                    return handleRequest(operation, payload);
                } else {
                    ObjectNode request = client.request("CONTROLLER_REQUEST");
                    request.put("operation", operation);
                    request.set("payload", payload);
                    return client.send(controller, request, 10_000).get("result");
                }
            } catch (BrokerException e) {
                if (e.code() != ErrorCode.NOT_CONTROLLER && e.code() != ErrorCode.CONTROLLER_NOT_AVAILABLE) {
                    throw e;
                }
                lastError = e;
            } catch (IOException e) {
                lastError = new BrokerException(ErrorCode.CONTROLLER_NOT_AVAILABLE,
                        "Controller " + controller + " unreachable: " + e.getMessage());
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        throw lastError != null ? lastError
                : new BrokerException(ErrorCode.CONTROLLER_NOT_AVAILABLE, "Controller request timed out");
    }

    /** Executes a controller request on this broker; fails with NOT_CONTROLLER unless it is the active controller. */
    public synchronized JsonNode handleRequest(String operation, JsonNode payload) {
        if (!active && localBrokerId.equals(currentControllerId())) {
            activate();
        }
        if (!active) {
            throw new BrokerException(ErrorCode.NOT_CONTROLLER, localBrokerId + " is not the controller");
        }
        return switch (operation) {
            case "CREATE_TOPIC" -> createTopic(
                    payload.path("topic").asText(),
                    payload.path("partitions").asInt(),
                    payload.path("replicationFactor").asInt());
            case "DELETE_TOPIC" -> deleteTopic(payload.path("topic").asText());
            case "ALTER_ISR" -> alterIsr(payload);
            case "ADOPT_TOPIC" -> adoptTopic(
                    payload.path("topic").asText(),
                    payload.path("partitions").asInt(),
                    payload.path("brokerId").asText());
            default -> throw new BrokerException(ErrorCode.INVALID_REQUEST, "Unknown controller operation " + operation);
        };
    }

    private JsonNode createTopic(String name, int partitions, int replicationFactor) {
        TopicManager.validateTopicName(name);
        if (partitions < 1 || partitions > 1000) {
            throw new BrokerException(ErrorCode.INVALID_REQUEST, "Partition count must be between 1 and 1000");
        }
        ClusterMetadata current = metadataManager.current();
        if (current.topic(name) != null) {
            throw new BrokerException(ErrorCode.TOPIC_ALREADY_EXISTS, "Topic already exists: " + name);
        }
        List<String> brokers = new ArrayList<>(registry.aliveBrokers());
        brokers.retainAll(clusterConfig.getBrokers().keySet());
        if (replicationFactor < 1 || replicationFactor > brokers.size()) {
            throw new BrokerException(ErrorCode.INVALID_REPLICATION_FACTOR,
                    "Replication factor must be between 1 and the number of available brokers (" + brokers.size() + ")");
        }
        int start = Math.floorMod(name.hashCode(), brokers.size());
        List<PartitionMetadata> assignments = new ArrayList<>();
        for (int p = 0; p < partitions; p++) {
            List<String> replicas = new ArrayList<>();
            for (int r = 0; r < replicationFactor; r++) {
                replicas.add(brokers.get((start + p + r) % brokers.size()));
            }
            assignments.add(new PartitionMetadata(p, replicas.getFirst(), 0, replicas, replicas));
        }
        TopicMetadata topic = new TopicMetadata(
                name, UUID.randomUUID().toString(), replicationFactor, System.currentTimeMillis(), null, assignments);
        Map<String, TopicMetadata> topics = new TreeMap<>(current.topics());
        topics.put(name, topic);
        commit(topics, true);
        events.info(EventLog.Category.TOPIC, "TOPIC_CREATED",
                "Created topic " + name + " with " + partitions + " partition(s), replication factor " + replicationFactor);
        return json.valueToTree(topic);
    }

    private JsonNode deleteTopic(String name) {
        ClusterMetadata current = metadataManager.current();
        if (current.topic(name) == null) {
            throw new BrokerException(ErrorCode.UNKNOWN_TOPIC, "Topic does not exist: " + name);
        }
        Map<String, TopicMetadata> topics = new TreeMap<>(current.topics());
        topics.remove(name);
        commit(topics, true);
        events.info(EventLog.Category.TOPIC, "TOPIC_DELETED", "Deleted topic " + name);
        return json.createObjectNode().put("topic", name).put("deleted", true);
    }

    private JsonNode adoptTopic(String name, int partitions, String brokerId) {
        TopicManager.validateTopicName(name);
        ClusterMetadata current = metadataManager.current();
        TopicMetadata existing = current.topic(name);
        if (existing != null) {
            if (brokerId.equals(existing.adoptedFrom())) {
                return json.valueToTree(existing);
            }
            throw new BrokerException(ErrorCode.TOPIC_ALREADY_EXISTS, "Topic already exists: " + name);
        }
        if (!clusterConfig.getBrokers().containsKey(brokerId) || partitions < 1) {
            throw new BrokerException(ErrorCode.INVALID_REQUEST, "Invalid adoption request");
        }
        List<PartitionMetadata> assignments = new ArrayList<>();
        for (int p = 0; p < partitions; p++) {
            assignments.add(new PartitionMetadata(p, brokerId, 0, List.of(brokerId), List.of(brokerId)));
        }
        TopicMetadata topic = new TopicMetadata(
                name, UUID.randomUUID().toString(), 1, System.currentTimeMillis(), brokerId, assignments);
        Map<String, TopicMetadata> topics = new TreeMap<>(current.topics());
        topics.put(name, topic);
        commit(topics);
        events.info(EventLog.Category.TOPIC, "TOPIC_ADOPTED",
                "Registered pre-existing local topic " + name + " from " + brokerId + " (replication factor 1)");
        return json.valueToTree(topic);
    }

    private JsonNode alterIsr(JsonNode payload) {
        String topicName = payload.path("topic").asText();
        int partitionId = payload.path("partition").asInt(-1);
        String leader = payload.path("leader").asText();
        int leaderEpoch = payload.path("leaderEpoch").asInt(-1);
        List<String> requested = new ArrayList<>();
        for (JsonNode node : (ArrayNode) payload.path("isr")) {
            requested.add(node.asText());
        }

        ClusterMetadata current = metadataManager.current();
        TopicMetadata topic = current.topic(topicName);
        PartitionMetadata partition = topic == null ? null : topic.partition(partitionId);
        if (partition == null) {
            throw new BrokerException(ErrorCode.UNKNOWN_PARTITION, "Unknown partition " + topicName + "-" + partitionId);
        }
        if (!leader.equals(partition.leader()) || leaderEpoch != partition.leaderEpoch()) {
            throw new BrokerException(ErrorCode.FENCED_LEADER_EPOCH,
                    "ISR change from " + leader + " at epoch " + leaderEpoch + " rejected; current leader "
                            + partition.leader() + " at epoch " + partition.leaderEpoch());
        }
        Set<String> isr = new LinkedHashSet<>(requested);
        if (isr.isEmpty() || !isr.contains(leader) || !partition.replicas().containsAll(isr)) {
            throw new BrokerException(ErrorCode.INVALID_REQUEST, "Invalid ISR " + requested);
        }
        Set<String> alive = registry.aliveBrokers();
        for (String member : isr) {
            if (!partition.isr().contains(member) && !alive.contains(member)) {
                throw new BrokerException(ErrorCode.BROKER_NOT_AVAILABLE, member + " is not available");
            }
        }
        List<String> ordered = partition.replicas().stream().filter(isr::contains).toList();
        if (ordered.equals(partition.isr())) {
            return json.valueToTree(partition);
        }
        PartitionMetadata updated = partition.withIsr(ordered);
        Map<String, TopicMetadata> topics = new TreeMap<>(current.topics());
        topics.put(topicName, topic.withPartition(updated));
        commit(topics);
        boolean expand = ordered.size() > partition.isr().size();
        events.record(expand ? EventLog.Severity.INFO : EventLog.Severity.WARN, EventLog.Category.REPLICATION,
                expand ? "ISR_EXPAND" : "ISR_SHRINK",
                topicName + "-" + partitionId + " ISR " + partition.isr() + " -> " + ordered);
        return json.valueToTree(updated);
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
        broadcaster.shutdownNow();
    }
}
