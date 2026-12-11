package org.blackbox.replication;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.blackbox.broker.BrokerConfig;
import org.blackbox.cluster.ClusterController;
import org.blackbox.cluster.ClusterMetadata;
import org.blackbox.cluster.MetadataManager;
import org.blackbox.cluster.PartitionMetadata;
import org.blackbox.cluster.TopicMetadata;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;
import org.blackbox.events.EventLog;
import org.blackbox.metrics.BrokerStats;
import org.blackbox.storage.LogRecord;
import org.blackbox.storage.PartitionLog;
import org.blackbox.storage.ProducerSequenceException;
import org.blackbox.topic.TopicManager;
import org.blackbox.topic.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Manages the partition replicas stored on this broker.
 *
 * <h2>Leader</h2>
 * Appends client records with the current leader epoch, tracks each
 * follower's log end offset from its fetch requests and advances the
 * <em>high watermark</em> (HW) to the smallest log end offset in the ISR.
 * Records below the HW are committed and visible to consumers.
 * {@code acks=all} produce requests complete once the HW passes their offset.
 * Followers that stop catching up for {@code replica.lag.time.max.ms} are
 * proposed for removal from the ISR; followers that catch up are proposed for
 * re-admission. ISR changes are committed by the controller. Until a shrink
 * is committed the HW is still computed over the larger ISR, so a leader that
 * cannot reach the controller cannot acknowledge {@code acks=all} writes.
 *
 * <h2>Follower</h2>
 * The {@link ReplicaFetcherManager} pulls records from the leader into the
 * local log. After a leadership change a follower first asks the leader for
 * the end offset of its latest epoch and truncates divergent records.
 */
public class ReplicaManager implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ReplicaManager.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final long PENDING_ISR_TIMEOUT_MS = 10_000;
    private static final int MAX_FETCH_RECORDS = 5_000;

    public enum Role { LEADER, FOLLOWER, OFFLINE }

    public record ProduceResult(String topic, int partition, long offset, boolean duplicate, String leader, int leaderEpoch) {
    }

    public record ReadResult(List<LogRecord> records, long highWatermark, long logStartOffset, long logEndOffset) {
    }

    public record PartitionOffsets(long logStartOffset, long highWatermark, long logEndOffset) {
    }

    public record FetchRequestPartition(String topic, int partition, int leaderEpoch, long fetchOffset) {
    }

    public record FetchResponsePartition(
            String topic,
            int partition,
            ErrorCode error,
            String errorMessage,
            List<LogRecord> records,
            long highWatermark,
            long logEndOffset,
            long logStartOffset
    ) {
    }

    public record FollowerTarget(TopicPartition tp, int leaderEpoch, boolean needsTruncation, long fetchOffset, int latestEpoch) {
    }

    public record FollowerStatus(
            String brokerId,
            long logEndOffset,
            long lag,
            boolean inSync,
            long lastCaughtUpMsAgo,
            long lastFetchMsAgo
    ) {
    }

    public record ReplicaStatus(
            String topic,
            int partition,
            Role role,
            String leader,
            int leaderEpoch,
            List<String> replicas,
            List<String> isr,
            List<String> pendingIsr,
            long logStartOffset,
            long highWatermark,
            long logEndOffset,
            long sizeBytes,
            int segments,
            List<FollowerStatus> followers
    ) {
    }

    private record DelayedProduce(long requiredHighWatermark, CompletableFuture<ProduceResult> future, ProduceResult result) {
    }

    private static final class FollowerState {
        long logEndOffset = -1;
        long lastFetchTime;
        long lastCaughtUpTime;
        long lastFetchLeaderEndOffset;
    }

    private static final class Partition {
        final TopicPartition tp;
        final String topicId;
        final PartitionLog log;
        Role role = Role.OFFLINE;
        String leaderId;
        int leaderEpoch = -1;
        List<String> replicas = List.of();
        List<String> isr = List.of();
        List<String> pendingIsr;
        long pendingSince;
        long highWatermark;
        long leaderEpochStartOffset;
        boolean needsTruncation;
        final Map<String, FollowerState> followers = new HashMap<>();
        final Deque<DelayedProduce> waiting = new ArrayDeque<>();

        Partition(TopicPartition tp, String topicId, PartitionLog log) {
            this.tp = tp;
            this.topicId = topicId;
            this.log = log;
        }
    }

    private final BrokerConfig config;
    private final String localBrokerId;
    private final TopicManager topicManager;
    private final MetadataManager metadataManager;
    private final ClusterController controller;
    private final EventLog events;
    private final BrokerStats stats;
    private final Map<TopicPartition, Partition> partitions = new ConcurrentHashMap<>();
    private final Set<String> legacyTopics = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService scheduler;
    private final ExecutorService isrSender;
    private final Object dataLock = new Object();
    private long dataVersion;
    private final Path checkpointFile;
    private Map<String, Long> storedHighWatermarks = Map.of();
    private volatile boolean closed;

    public ReplicaManager(
            BrokerConfig config,
            TopicManager topicManager,
            MetadataManager metadataManager,
            ClusterController controller,
            EventLog events,
            BrokerStats stats
    ) {
        this.config = config;
        this.localBrokerId = config.brokerId();
        this.topicManager = topicManager;
        this.metadataManager = metadataManager;
        this.controller = controller;
        this.events = events;
        this.stats = stats;
        this.checkpointFile = config.dataDirectory().resolve("__cluster").resolve("high-watermarks.json");
        this.scheduler = Executors.newScheduledThreadPool(2,
                Thread.ofPlatform().name("replica-manager-" + localBrokerId + "-", 0).daemon(true).factory());
        this.isrSender = Executors.newSingleThreadExecutor(
                Thread.ofPlatform().name("isr-updates-" + localBrokerId).daemon(true).factory());
    }

    public void start() {
        storedHighWatermarks = readCheckpoint();
        topicManager.localTopics().forEach((name, topic) -> {
            if (topic.topicId() == null) {
                legacyTopics.add(name);
            }
        });
        metadataManager.addListener(this::onMetadataUpdate);
        metadataManager.replay();

        long isrInterval = Math.max(100, config.replicaLagTimeMaxMs() / 4);
        scheduler.scheduleWithFixedDelay(this::safeCheckIsr, isrInterval, isrInterval, TimeUnit.MILLISECONDS);
        scheduler.scheduleWithFixedDelay(this::writeCheckpoint, 5, 5, TimeUnit.SECONDS);
        scheduler.scheduleWithFixedDelay(this::applyRetention,
                config.retentionCheckIntervalMs(), config.retentionCheckIntervalMs(), TimeUnit.MILLISECONDS);
    }

    /** Local topics that predate cluster metadata and still need to be registered with the controller. */
    public Map<String, Integer> pendingLegacyTopics() {
        Map<String, Integer> result = new TreeMap<>();
        Map<String, TopicManager.LocalTopic> local = topicManager.localTopics();
        for (String name : legacyTopics) {
            TopicManager.LocalTopic topic = local.get(name);
            if (topic != null) {
                result.put(name, topic.partitions().size());
            }
        }
        return result;
    }

    // ------------------------------------------------------------------ metadata

    private synchronized void onMetadataUpdate(ClusterMetadata metadata) {
        if (closed) {
            return;
        }
        Set<TopicPartition> hosted = new HashSet<>();
        for (TopicMetadata topic : metadata.topics().values()) {
            for (PartitionMetadata partition : topic.partitions()) {
                if (!partition.replicas().contains(localBrokerId)) {
                    continue;
                }
                TopicPartition tp = new TopicPartition(topic.name(), partition.partition());
                hosted.add(tp);
                try {
                    applyPartition(topic, partition);
                } catch (IOException | RuntimeException e) {
                    events.error(EventLog.Category.REPLICATION, "REPLICA_INIT_FAILED",
                            "Could not initialise replica " + tp + ": " + e.getMessage());
                }
            }
        }
        for (TopicPartition tp : List.copyOf(partitions.keySet())) {
            if (!hosted.contains(tp)) {
                removePartition(tp, metadata.topic(tp.topic()) == null ? "topic deleted" : "replica reassigned");
            }
        }
        if (metadata.version() > 0) {
            for (TopicPartition tp : topicManager.allLogs().keySet()) {
                if (!partitions.containsKey(tp) && topicManager.topicId(tp.topic()) != null) {
                    try {
                        topicManager.deletePartition(tp.topic(), tp.partition());
                        log.info("Removed local data for {} (not hosted on this broker)", tp);
                    } catch (IOException e) {
                        log.warn("Could not delete local data for {}: {}", tp, e.getMessage());
                    }
                }
            }
        }
    }

    private void applyPartition(TopicMetadata topic, PartitionMetadata metadata) throws IOException {
        TopicPartition tp = new TopicPartition(topic.name(), metadata.partition());
        Partition partition = partitions.get(tp);
        if (partition != null && !partition.topicId.equals(topic.topicId())) {
            removePartition(tp, "topic recreated");
            partition = null;
        }
        if (partition == null) {
            if (legacyTopics.contains(topic.name())) {
                resolveLegacyTopic(topic);
            }
            PartitionLog partitionLog = topicManager.getOrCreateLog(topic.name(), metadata.partition(), topic.topicId());
            partition = new Partition(tp, topic.topicId(), partitionLog);
            long stored = storedHighWatermarks.getOrDefault(checkpointKey(tp), 0L);
            partition.highWatermark = Math.max(partitionLog.logStartOffset(), Math.min(stored, partitionLog.logEndOffset()));
            partitions.put(tp, partition);
        }

        synchronized (partition) {
            boolean leadershipChanged = partition.leaderEpoch != metadata.leaderEpoch()
                    || !Objects.equals(partition.leaderId, metadata.leader());
            partition.replicas = metadata.replicas();
            partition.isr = metadata.isr();
            if (partition.pendingIsr != null && (leadershipChanged || partition.pendingIsr.equals(metadata.isr()))) {
                partition.pendingIsr = null;
            }
            partition.leaderId = metadata.leader();
            partition.leaderEpoch = metadata.leaderEpoch();

            if (localBrokerId.equals(metadata.leader())) {
                if (partition.role != Role.LEADER || leadershipChanged) {
                    becomeLeader(partition);
                }
                advanceHighWatermark(partition);
            } else if (metadata.leader() != null) {
                if (partition.role != Role.FOLLOWER || leadershipChanged) {
                    becomeFollower(partition);
                }
            } else if (partition.role != Role.OFFLINE) {
                partition.role = Role.OFFLINE;
                failWaiting(partition, new BrokerException(ErrorCode.LEADER_NOT_AVAILABLE,
                        tp + " has no leader"));
            }
        }
    }

    private void resolveLegacyTopic(TopicMetadata topic) throws IOException {
        legacyTopics.remove(topic.name());
        if (localBrokerId.equals(topic.adoptedFrom())) {
            topicManager.assignTopicId(topic.name(), topic.topicId());
            log.info("Local legacy data for {} adopted as topic {}", topic.name(), topic.topicId());
        } else {
            Path aside = topicManager.moveAside(topic.name());
            events.warn(EventLog.Category.STORAGE, "LEGACY_DATA_SET_ASIDE",
                    "Local legacy data for " + topic.name() + " conflicts with cluster topic " + topic.topicId()
                            + "; moved to " + aside.getFileName());
        }
    }

    private void becomeLeader(Partition partition) {
        partition.role = Role.LEADER;
        partition.needsTruncation = false;
        partition.followers.clear();
        long now = System.currentTimeMillis();
        for (String replica : partition.replicas) {
            if (!replica.equals(localBrokerId)) {
                FollowerState state = new FollowerState();
                state.lastCaughtUpTime = now;
                partition.followers.put(replica, state);
            }
        }
        partition.leaderEpochStartOffset = partition.log.logEndOffset();
        events.info(EventLog.Category.REPLICATION, "BECAME_LEADER",
                localBrokerId + " is leader of " + partition.tp + " at epoch " + partition.leaderEpoch
                        + " (log end " + partition.log.logEndOffset() + ", high watermark " + partition.highWatermark + ")");
    }

    private void becomeFollower(Partition partition) {
        boolean wasLeader = partition.role == Role.LEADER;
        partition.role = Role.FOLLOWER;
        partition.followers.clear();
        partition.needsTruncation = true;
        failWaiting(partition, notLeader(partition));
        if (wasLeader) {
            events.info(EventLog.Category.REPLICATION, "BECAME_FOLLOWER",
                    localBrokerId + " is now a follower of " + partition.leaderId + " for " + partition.tp
                            + " at epoch " + partition.leaderEpoch);
        }
    }

    private void removePartition(TopicPartition tp, String reason) {
        Partition partition = partitions.remove(tp);
        if (partition == null) {
            return;
        }
        synchronized (partition) {
            partition.role = Role.OFFLINE;
            failWaiting(partition, new BrokerException(ErrorCode.UNKNOWN_TOPIC, tp + " removed: " + reason));
        }
        try {
            topicManager.deletePartition(tp.topic(), tp.partition());
            log.info("Removed replica {} ({})", tp, reason);
        } catch (IOException e) {
            events.error(EventLog.Category.STORAGE, "REPLICA_DELETE_FAILED",
                    "Could not delete replica " + tp + ": " + e.getMessage());
        }
    }

    // ------------------------------------------------------------------ leader: produce

    /**
     * Appends a record as leader.
     *
     * @param acks 0 or 1 complete after the local append; -1 (all) completes when
     *             every in-sync replica has the record
     */
    public CompletableFuture<ProduceResult> appendAsLeader(
            TopicPartition tp,
            String key,
            String value,
            long timestamp,
            int acks,
            String producerId,
            long sequence,
            long timeoutMs
    ) throws IOException {
        Partition partition = partitions.get(tp);
        if (partition == null) {
            throw notLeaderForUnknown(tp);
        }
        CompletableFuture<ProduceResult> future;
        synchronized (partition) {
            if (partition.role != Role.LEADER) {
                throw notLeader(partition);
            }
            if (config.requireQuorumForWrites() && !controller.hasQuorum()) {
                throw new BrokerException(ErrorCode.QUORUM_UNAVAILABLE,
                        localBrokerId + " cannot see a majority of brokers and refuses writes to avoid split-brain");
            }
            int minIsr = Math.min(config.minInsyncReplicas(), partition.replicas.size());
            if (acks == -1 && partition.isr.size() < minIsr) {
                throw new BrokerException(ErrorCode.NOT_ENOUGH_REPLICAS,
                        tp + " has " + partition.isr.size() + " in-sync replica(s); acks=all requires " + minIsr);
            }
            PartitionLog.AppendResult appended;
            try {
                appended = partition.log.appendAsLeader(key, value, timestamp, partition.leaderEpoch, producerId, sequence);
            } catch (ProducerSequenceException e) {
                throw new BrokerException(ErrorCode.OUT_OF_ORDER_SEQUENCE, e.getMessage());
            }
            ProduceResult result = new ProduceResult(tp.topic(), tp.partition(), appended.offset(),
                    appended.duplicate(), localBrokerId, partition.leaderEpoch);
            if (!appended.duplicate()) {
                stats.recordProduced(1);
            }
            advanceHighWatermark(partition);
            if (acks != -1 || appended.offset() < 0 || partition.highWatermark > appended.offset()) {
                future = CompletableFuture.completedFuture(result);
            } else {
                future = new CompletableFuture<>();
                partition.waiting.addLast(new DelayedProduce(appended.offset() + 1, future, result));
                CompletableFuture<ProduceResult> pending = future;
                scheduler.schedule(() -> pending.completeExceptionally(new BrokerException(
                        ErrorCode.REQUEST_TIMED_OUT,
                        "Record " + tp + "@" + appended.offset() + " was written by the leader but not acknowledged by all "
                                + "in-sync replicas within " + timeoutMs + " ms; it may still be committed")),
                        timeoutMs, TimeUnit.MILLISECONDS);
            }
        }
        signalData();
        return future;
    }

    private void advanceHighWatermark(Partition partition) {
        if (partition.role != Role.LEADER) {
            return;
        }
        long candidate = partition.log.logEndOffset();
        Set<String> effectiveIsr = new HashSet<>(partition.isr);
        if (partition.pendingIsr != null) {
            effectiveIsr.addAll(partition.pendingIsr);
        }
        for (String member : effectiveIsr) {
            if (member.equals(localBrokerId)) {
                continue;
            }
            FollowerState state = partition.followers.get(member);
            long end = state == null ? -1 : state.logEndOffset;
            candidate = Math.min(candidate, end < 0 ? partition.highWatermark : end);
        }
        if (candidate > partition.highWatermark) {
            partition.highWatermark = candidate;
            while (!partition.waiting.isEmpty()
                    && partition.waiting.peekFirst().requiredHighWatermark() <= partition.highWatermark) {
                DelayedProduce delayed = partition.waiting.pollFirst();
                delayed.future().complete(delayed.result());
            }
        }
    }

    private void failWaiting(Partition partition, BrokerException error) {
        DelayedProduce delayed;
        while ((delayed = partition.waiting.pollFirst()) != null) {
            delayed.future().completeExceptionally(error);
        }
    }

    // ------------------------------------------------------------------ leader: reads

    /** Reads committed records (below the high watermark) as leader. */
    public ReadResult readCommitted(TopicPartition tp, long offset, int maxRecords) throws IOException {
        Partition partition = requireLeader(tp);
        synchronized (partition) {
            if (offset < 0) {
                throw new BrokerException(ErrorCode.OFFSET_OUT_OF_RANGE, "Offset cannot be negative");
            }
            List<LogRecord> records = offset >= partition.highWatermark
                    ? List.of()
                    : partition.log.read(offset, partition.highWatermark, maxRecords, 4L * 1024 * 1024);
            return new ReadResult(records, partition.highWatermark,
                    partition.log.logStartOffset(), partition.log.logEndOffset());
        }
    }

    public PartitionOffsets offsets(TopicPartition tp) {
        Partition partition = requireLeader(tp);
        synchronized (partition) {
            return new PartitionOffsets(partition.log.logStartOffset(), partition.highWatermark,
                    partition.log.logEndOffset());
        }
    }

    private Partition requireLeader(TopicPartition tp) {
        Partition partition = partitions.get(tp);
        if (partition == null) {
            throw notLeaderForUnknown(tp);
        }
        synchronized (partition) {
            if (partition.role != Role.LEADER) {
                throw notLeader(partition);
            }
        }
        return partition;
    }

    // ------------------------------------------------------------------ leader: replica fetch

    /**
     * Serves a follower fetch. If no partition has new data the call waits up
     * to {@code maxWaitMs} for an append (long poll).
     */
    public List<FetchResponsePartition> handleReplicaFetch(
            String followerId,
            List<FetchRequestPartition> requests,
            long maxWaitMs,
            int maxBytes
    ) throws IOException {
        long deadline = System.currentTimeMillis() + Math.max(0, maxWaitMs);
        int perPartitionBytes = Math.max(64 * 1024, maxBytes / Math.max(1, requests.size()));
        while (true) {
            long observedVersion;
            synchronized (dataLock) {
                observedVersion = dataVersion;
            }
            List<FetchResponsePartition> responses = new ArrayList<>(requests.size());
            boolean hasData = false;
            for (FetchRequestPartition request : requests) {
                FetchResponsePartition response = serveFollower(followerId, request, perPartitionBytes);
                hasData |= response.error() != null || !response.records().isEmpty();
                responses.add(response);
            }
            long remaining = deadline - System.currentTimeMillis();
            if (hasData || remaining <= 0 || closed) {
                return responses;
            }
            synchronized (dataLock) {
                while (dataVersion == observedVersion && remaining > 0 && !closed) {
                    try {
                        dataLock.wait(remaining);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return responses;
                    }
                    remaining = deadline - System.currentTimeMillis();
                }
            }
        }
    }

    private FetchResponsePartition serveFollower(String followerId, FetchRequestPartition request, int maxBytes)
            throws IOException {
        TopicPartition tp = new TopicPartition(request.topic(), request.partition());
        Partition partition = partitions.get(tp);
        if (partition == null) {
            return fetchError(request, ErrorCode.NOT_LEADER, localBrokerId + " does not host " + tp, -1, -1, -1);
        }
        synchronized (partition) {
            long end = partition.log.logEndOffset();
            long start = partition.log.logStartOffset();
            if (partition.role != Role.LEADER) {
                return fetchError(request, ErrorCode.NOT_LEADER, localBrokerId + " is not leader of " + tp, -1, -1, -1);
            }
            if (request.leaderEpoch() < partition.leaderEpoch) {
                return fetchError(request, ErrorCode.FENCED_LEADER_EPOCH,
                        "Follower epoch " + request.leaderEpoch() + " is older than " + partition.leaderEpoch, -1, -1, -1);
            }
            if (request.leaderEpoch() > partition.leaderEpoch) {
                return fetchError(request, ErrorCode.UNKNOWN_LEADER_EPOCH,
                        "Follower epoch " + request.leaderEpoch() + " is newer than " + partition.leaderEpoch, -1, -1, -1);
            }
            if (!partition.replicas.contains(followerId)) {
                return fetchError(request, ErrorCode.NOT_REPLICA, followerId + " is not a replica of " + tp, -1, -1, -1);
            }
            if (request.fetchOffset() > end || request.fetchOffset() < start) {
                return fetchError(request, ErrorCode.OFFSET_OUT_OF_RANGE,
                        "Fetch offset " + request.fetchOffset() + " outside [" + start + ", " + end + "]",
                        partition.highWatermark, end, start);
            }

            FollowerState state = partition.followers.computeIfAbsent(followerId, id -> new FollowerState());
            long now = System.currentTimeMillis();
            if (request.fetchOffset() >= end) {
                state.lastCaughtUpTime = now;
            } else if (request.fetchOffset() >= state.lastFetchLeaderEndOffset) {
                state.lastCaughtUpTime = Math.max(state.lastCaughtUpTime, state.lastFetchTime);
            }
            state.lastFetchLeaderEndOffset = end;
            state.lastFetchTime = now;
            state.logEndOffset = request.fetchOffset();

            maybeExpandIsr(partition, followerId, state);
            advanceHighWatermark(partition);

            List<LogRecord> records = partition.log.read(request.fetchOffset(), end, MAX_FETCH_RECORDS, maxBytes);
            return new FetchResponsePartition(request.topic(), request.partition(), null, null, records,
                    partition.highWatermark, end, start);
        }
    }

    private static FetchResponsePartition fetchError(
            FetchRequestPartition request, ErrorCode code, String message, long hw, long end, long start) {
        return new FetchResponsePartition(request.topic(), request.partition(), code, message, List.of(), hw, end, start);
    }

    public PartitionLog.EpochEndOffset handleEpochEndOffset(TopicPartition tp, int leaderEpoch, int requestedEpoch) {
        Partition partition = requireLeader(tp);
        synchronized (partition) {
            if (leaderEpoch != partition.leaderEpoch) {
                throw new BrokerException(
                        leaderEpoch < partition.leaderEpoch ? ErrorCode.FENCED_LEADER_EPOCH : ErrorCode.UNKNOWN_LEADER_EPOCH,
                        "Epoch " + leaderEpoch + " does not match leader epoch " + partition.leaderEpoch);
            }
            return partition.log.endOffsetForEpoch(requestedEpoch);
        }
    }

    // ------------------------------------------------------------------ ISR management

    private void maybeExpandIsr(Partition partition, String followerId, FollowerState state) {
        if (partition.isr.contains(followerId) || partition.pendingIsr != null) {
            return;
        }
        if (state.logEndOffset >= partition.highWatermark && state.logEndOffset >= partition.leaderEpochStartOffset) {
            Set<String> expanded = new LinkedHashSet<>(partition.isr);
            expanded.add(followerId);
            proposeIsr(partition, partition.replicas.stream().filter(expanded::contains).toList());
        }
    }

    private void safeCheckIsr() {
        try {
            checkIsr();
        } catch (RuntimeException e) {
            log.error("ISR check failed", e);
        }
    }

    /** Proposes removal of followers that have not caught up within {@code replica.lag.time.max.ms}. */
    public void checkIsr() {
        long now = System.currentTimeMillis();
        for (Partition partition : partitions.values()) {
            synchronized (partition) {
                if (partition.role != Role.LEADER) {
                    continue;
                }
                if (partition.pendingIsr != null) {
                    if (now - partition.pendingSince > PENDING_ISR_TIMEOUT_MS) {
                        partition.pendingIsr = null;
                    }
                    continue;
                }
                List<String> lagging = new ArrayList<>();
                for (String member : partition.isr) {
                    if (member.equals(localBrokerId)) {
                        continue;
                    }
                    FollowerState state = partition.followers.get(member);
                    if (state == null || now - state.lastCaughtUpTime > config.replicaLagTimeMaxMs()) {
                        lagging.add(member);
                    }
                }
                if (!lagging.isEmpty()) {
                    List<String> shrunk = partition.isr.stream().filter(id -> !lagging.contains(id)).toList();
                    log.info("{}: followers {} are lagging; proposing ISR {}", partition.tp, lagging, shrunk);
                    proposeIsr(partition, shrunk);
                }
            }
        }
    }

    private void proposeIsr(Partition partition, List<String> isr) {
        partition.pendingIsr = isr;
        partition.pendingSince = System.currentTimeMillis();
        ObjectNode payload = JSON.createObjectNode()
                .put("topic", partition.tp.topic())
                .put("partition", partition.tp.partition())
                .put("leader", localBrokerId)
                .put("leaderEpoch", partition.leaderEpoch);
        payload.set("isr", JSON.valueToTree(isr));
        isrSender.submit(() -> {
            try {
                controller.submit("ALTER_ISR", payload);
            } catch (RuntimeException e) {
                synchronized (partition) {
                    if (partition.pendingIsr == isr) {
                        partition.pendingIsr = null;
                    }
                }
                log.warn("ISR change for {} to {} rejected: {}", partition.tp, isr, e.getMessage());
            }
        });
    }

    // ------------------------------------------------------------------ follower

    public List<FollowerTarget> followerTargets(String leaderId) {
        List<FollowerTarget> targets = new ArrayList<>();
        for (Partition partition : partitions.values()) {
            synchronized (partition) {
                if (partition.role == Role.FOLLOWER && leaderId.equals(partition.leaderId)) {
                    targets.add(new FollowerTarget(partition.tp, partition.leaderEpoch, partition.needsTruncation,
                            partition.log.logEndOffset(), partition.log.latestEpoch()));
                }
            }
        }
        return targets;
    }

    /** Marks truncation as unnecessary (empty local log). */
    public void skipTruncation(TopicPartition tp, int leaderEpoch) {
        Partition partition = partitions.get(tp);
        if (partition == null) {
            return;
        }
        synchronized (partition) {
            if (partition.role == Role.FOLLOWER && partition.leaderEpoch == leaderEpoch) {
                partition.needsTruncation = false;
            }
        }
    }

    /**
     * Truncates the local log so it does not contain records the leader does
     * not have, using the leader's end offset for the follower's latest epoch.
     */
    public void truncateToLeader(TopicPartition tp, int leaderEpoch, PartitionLog.EpochEndOffset leaderEnd)
            throws IOException {
        Partition partition = partitions.get(tp);
        if (partition == null) {
            return;
        }
        synchronized (partition) {
            if (partition.role != Role.FOLLOWER || partition.leaderEpoch != leaderEpoch) {
                return;
            }
            long end = partition.log.logEndOffset();
            long target;
            if (leaderEnd.epoch() < 0) {
                target = Math.min(partition.highWatermark, end);
            } else {
                PartitionLog.EpochEndOffset local = partition.log.endOffsetForEpoch(leaderEnd.epoch());
                long localEnd = local.epoch() < 0 ? partition.log.logStartOffset() : local.endOffset();
                target = Math.min(leaderEnd.endOffset(), localEnd);
            }
            if (target < end) {
                partition.log.truncateTo(target);
                events.warn(EventLog.Category.REPLICATION, "REPLICA_TRUNCATED",
                        tp + " truncated from " + end + " to " + target + " to match leader "
                                + partition.leaderId + " (epoch " + leaderEpoch + ")");
            }
            partition.highWatermark = Math.min(partition.highWatermark, partition.log.logEndOffset());
            partition.needsTruncation = false;
        }
    }

    /** Applies a fetch response from the leader. */
    public void applyFetchResponse(TopicPartition tp, int leaderEpoch, FetchResponsePartition response) throws IOException {
        Partition partition = partitions.get(tp);
        if (partition == null) {
            return;
        }
        synchronized (partition) {
            if (partition.role != Role.FOLLOWER || partition.leaderEpoch != leaderEpoch) {
                return;
            }
            if (response.error() != null) {
                if (response.error() == ErrorCode.OFFSET_OUT_OF_RANGE) {
                    long end = partition.log.logEndOffset();
                    if (end < response.logStartOffset()) {
                        partition.log.truncateFullyAndStartAt(response.logStartOffset());
                        partition.highWatermark = response.logStartOffset();
                        events.warn(EventLog.Category.REPLICATION, "REPLICA_RESET",
                                tp + " restarted at leader log start " + response.logStartOffset());
                    } else if (end > response.logEndOffset()) {
                        partition.needsTruncation = true;
                    }
                } else {
                    log.debug("Fetch for {} from {} failed: {} {}", tp, partition.leaderId,
                            response.error(), response.errorMessage());
                }
                return;
            }
            int written = partition.log.appendAsFollower(response.records());
            stats.recordReplicated(written);
            partition.highWatermark = Math.min(response.highWatermark(), partition.log.logEndOffset());
        }
    }

    // ------------------------------------------------------------------ status

    public List<ReplicaStatus> statuses() {
        List<ReplicaStatus> result = new ArrayList<>();
        long now = System.currentTimeMillis();
        for (Partition partition : partitions.values()) {
            synchronized (partition) {
                long end = partition.log.logEndOffset();
                List<FollowerStatus> followers = new ArrayList<>();
                if (partition.role == Role.LEADER) {
                    for (String replica : partition.replicas) {
                        if (replica.equals(localBrokerId)) {
                            continue;
                        }
                        FollowerState state = partition.followers.get(replica);
                        long followerEnd = state == null ? -1 : state.logEndOffset;
                        followers.add(new FollowerStatus(
                                replica,
                                followerEnd,
                                followerEnd < 0 ? -1 : Math.max(0, end - followerEnd),
                                partition.isr.contains(replica),
                                state == null || state.lastCaughtUpTime == 0 ? -1 : now - state.lastCaughtUpTime,
                                state == null || state.lastFetchTime == 0 ? -1 : now - state.lastFetchTime
                        ));
                    }
                }
                result.add(new ReplicaStatus(
                        partition.tp.topic(), partition.tp.partition(), partition.role, partition.leaderId,
                        partition.leaderEpoch, partition.replicas, partition.isr, partition.pendingIsr,
                        partition.log.logStartOffset(), partition.highWatermark, end,
                        partition.log.sizeInBytes(), partition.log.segmentCount(), followers
                ));
            }
        }
        result.sort((a, b) -> a.topic().equals(b.topic())
                ? Integer.compare(a.partition(), b.partition()) : a.topic().compareTo(b.topic()));
        return result;
    }

    public Role role(TopicPartition tp) {
        Partition partition = partitions.get(tp);
        if (partition == null) {
            return null;
        }
        synchronized (partition) {
            return partition.role;
        }
    }

    // ------------------------------------------------------------------ housekeeping

    private void applyRetention() {
        long now = System.currentTimeMillis();
        for (Partition partition : partitions.values()) {
            try {
                int deleted;
                synchronized (partition) {
                    deleted = partition.log.deleteExpiredSegments(now, partition.highWatermark);
                }
                if (deleted > 0) {
                    events.info(EventLog.Category.STORAGE, "RETENTION",
                            "Deleted " + deleted + " expired segment(s) of " + partition.tp
                                    + "; log now starts at " + partition.log.logStartOffset());
                }
            } catch (IOException | RuntimeException e) {
                events.error(EventLog.Category.STORAGE, "RETENTION_FAILED",
                        "Retention for " + partition.tp + " failed: " + e.getMessage());
            }
        }
    }

    private static String checkpointKey(TopicPartition tp) {
        return tp.topic() + "/" + tp.partition();
    }

    private Map<String, Long> readCheckpoint() {
        if (!Files.exists(checkpointFile)) {
            return Map.of();
        }
        try {
            return JSON.readValue(checkpointFile.toFile(), new TypeReference<Map<String, Long>>() {
            });
        } catch (IOException e) {
            log.warn("Ignoring unreadable high-watermark checkpoint: {}", e.getMessage());
            return Map.of();
        }
    }

    private void writeCheckpoint() {
        Map<String, Long> values = new TreeMap<>();
        for (Partition partition : partitions.values()) {
            synchronized (partition) {
                values.put(checkpointKey(partition.tp), partition.highWatermark);
            }
        }
        try {
            Files.createDirectories(checkpointFile.getParent());
            Path temp = checkpointFile.resolveSibling("high-watermarks.json.tmp");
            JSON.writeValue(temp.toFile(), values);
            Files.move(temp, checkpointFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            log.warn("Could not write high-watermark checkpoint: {}", e.getMessage());
        }
    }

    private void signalData() {
        synchronized (dataLock) {
            dataVersion++;
            dataLock.notifyAll();
        }
    }

    private BrokerException notLeader(Partition partition) {
        Map<String, Object> details = new HashMap<>();
        if (partition.leaderId != null) {
            details.put("leader", partition.leaderId);
        }
        details.put("leaderEpoch", partition.leaderEpoch);
        return new BrokerException(
                partition.leaderId == null ? ErrorCode.LEADER_NOT_AVAILABLE : ErrorCode.NOT_LEADER,
                localBrokerId + " is not the leader of " + partition.tp
                        + (partition.leaderId == null ? "; no leader is available" : "; leader is " + partition.leaderId),
                details);
    }

    private BrokerException notLeaderForUnknown(TopicPartition tp) {
        PartitionMetadata metadata = metadataManager.current().partition(tp.topic(), tp.partition());
        if (metadata == null) {
            return new BrokerException(ErrorCode.UNKNOWN_TOPIC, "Unknown topic partition " + tp);
        }
        Map<String, Object> details = new HashMap<>();
        if (metadata.leader() != null) {
            details.put("leader", metadata.leader());
        }
        return new BrokerException(
                metadata.leader() == null ? ErrorCode.LEADER_NOT_AVAILABLE : ErrorCode.NOT_LEADER,
                localBrokerId + " is not a replica of " + tp, details);
    }

    @Override
    public void close() {
        closed = true;
        signalData();
        scheduler.shutdownNow();
        isrSender.shutdownNow();
        writeCheckpoint();
        for (Partition partition : partitions.values()) {
            synchronized (partition) {
                failWaiting(partition, new BrokerException(ErrorCode.BROKER_NOT_AVAILABLE, "Broker shutting down"));
            }
        }
    }
}
