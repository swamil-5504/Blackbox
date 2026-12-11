package org.blackbox.topic;

import org.blackbox.storage.LegacyLogMigrator;
import org.blackbox.storage.LogConfig;
import org.blackbox.storage.PartitionLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Owns the partition logs stored on this broker.
 *
 * <p>Layout: {@code <data>/<topic>/partition-<n>/<segments>} plus an optional
 * {@code <data>/<topic>/topic.id} file that ties local data to a cluster topic
 * ID. Directories whose names start with {@code __} are reserved for broker
 * state. Logs in the original single-file layout ({@code partition-<n>.log})
 * are migrated on startup.</p>
 *
 * <p>Which partitions a broker hosts is decided by cluster metadata; this
 * class only manages local storage.</p>
 */
public class TopicManager implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(TopicManager.class);
    private static final Pattern PARTITION_DIR = Pattern.compile("partition-(\\d+)");
    private static final Pattern LEGACY_PARTITION_FILE = Pattern.compile("partition-(\\d+)\\.log");
    private static final String TOPIC_ID_FILE = "topic.id";
    public static final String RESERVED_PREFIX = "__";

    /** A topic as found on local disk. {@code topicId} is null for data that predates cluster metadata. */
    public record LocalTopic(String name, String topicId, Set<Integer> partitions) {
    }

    private final Path dataDirectory;
    private final LogConfig logConfig;
    private final Map<TopicPartition, PartitionLog> logs = new TreeMap<>();
    private final Map<String, String> topicIds = new HashMap<>();
    private boolean closed;

    public TopicManager(Path dataDirectory) throws IOException {
        this(dataDirectory, LogConfig.DEFAULT);
    }

    public TopicManager(Path dataDirectory, LogConfig logConfig) throws IOException {
        this.dataDirectory = dataDirectory;
        this.logConfig = logConfig;
        Files.createDirectories(dataDirectory);
        recoverExistingTopics();
    }

    public static void validateTopicName(String topicName) {
        if (topicName == null
                || !topicName.matches("[a-zA-Z0-9._-]{1,200}")
                || topicName.equals(".")
                || topicName.equals("..")) {
            throw new IllegalArgumentException("Invalid topic name");
        }
        if (topicName.startsWith(RESERVED_PREFIX)) {
            throw new IllegalArgumentException("Topic names starting with '__' are reserved");
        }
    }

    // ------------------------------------------------------------------ queries

    public synchronized PartitionLog getLog(String topicName, int partition) {
        return logs.get(new TopicPartition(topicName, partition));
    }

    /** Returns the local log or throws if this broker does not store the partition. */
    public synchronized PartitionLog getPartitionLog(String topicName, int partitionNumber) {
        if (topicPartitions(topicName).isEmpty()) {
            throw new IllegalArgumentException("Topic does not exist: " + topicName);
        }
        PartitionLog partitionLog = logs.get(new TopicPartition(topicName, partitionNumber));
        if (partitionLog == null) {
            throw new IllegalArgumentException("Invalid partition number: " + partitionNumber);
        }
        return partitionLog;
    }

    /** Number of partitions of the topic stored locally. */
    public synchronized int getPartitionCount(String topicName) {
        int count = topicPartitions(topicName).size();
        if (count == 0) {
            throw new IllegalArgumentException("Topic does not exist: " + topicName);
        }
        return count;
    }

    public synchronized Set<String> listTopics() {
        Set<String> names = new TreeSet<>();
        for (TopicPartition tp : logs.keySet()) {
            names.add(tp.topic());
        }
        return Set.copyOf(names);
    }

    public synchronized Map<TopicPartition, PartitionLog> allLogs() {
        return Map.copyOf(logs);
    }

    public synchronized Map<String, LocalTopic> localTopics() {
        Map<String, Set<Integer>> partitions = new TreeMap<>();
        for (TopicPartition tp : logs.keySet()) {
            partitions.computeIfAbsent(tp.topic(), k -> new TreeSet<>()).add(tp.partition());
        }
        Map<String, LocalTopic> result = new TreeMap<>();
        partitions.forEach((name, set) ->
                result.put(name, new LocalTopic(name, topicIds.get(name), Set.copyOf(set))));
        return result;
    }

    public synchronized String topicId(String topicName) {
        return topicIds.get(topicName);
    }

    private Set<Integer> topicPartitions(String topicName) {
        Set<Integer> result = new HashSet<>();
        for (TopicPartition tp : logs.keySet()) {
            if (tp.topic().equals(topicName)) {
                result.add(tp.partition());
            }
        }
        return result;
    }

    // ------------------------------------------------------------------ mutation

    /**
     * Creates every partition of a topic locally, without a cluster topic ID.
     * Used for standalone storage tests; brokers create logs through
     * {@link #getOrCreateLog(String, int, String)}.
     */
    public synchronized void createTopic(String topicName, int partitionCount) throws IOException {
        validateTopicName(topicName);
        if (partitionCount <= 0) {
            throw new IllegalArgumentException("Partition count must be greater than zero");
        }
        if (!topicPartitions(topicName).isEmpty() || Files.exists(dataDirectory.resolve(topicName))) {
            throw new IllegalArgumentException("Topic already exists: " + topicName);
        }
        for (int i = 0; i < partitionCount; i++) {
            openLog(new TopicPartition(topicName, i));
        }
        log.info("Created local topic {} with {} partition(s)", topicName, partitionCount);
    }

    /**
     * Returns the local log for a replica, creating it if needed. If local data
     * belongs to a different topic ID (the topic was deleted and recreated),
     * the stale data is removed first.
     */
    public synchronized PartitionLog getOrCreateLog(String topicName, int partition, String topicId)
            throws IOException {
        ensureOpen();
        validateTopicName(topicName);
        String existingId = topicIds.get(topicName);
        if (existingId != null && topicId != null && !existingId.equals(topicId)) {
            log.warn("Removing stale local data for topic {} (topic ID {} != {})", topicName, existingId, topicId);
            deleteTopic(topicName);
        }
        if (topicId != null && !topicId.equals(topicIds.get(topicName))) {
            writeTopicId(topicName, topicId);
        }
        TopicPartition tp = new TopicPartition(topicName, partition);
        PartitionLog existing = logs.get(tp);
        return existing != null ? existing : openLog(tp);
    }

    /** Records the cluster topic ID for local data that has none (adopted legacy data). */
    public synchronized void assignTopicId(String topicName, String topicId) throws IOException {
        writeTopicId(topicName, topicId);
    }

    public synchronized void deletePartition(String topicName, int partition) throws IOException {
        PartitionLog removed = logs.remove(new TopicPartition(topicName, partition));
        if (removed != null) {
            removed.deleteAll();
        }
        if (topicPartitions(topicName).isEmpty()) {
            deleteTopicDirectory(topicName);
        }
    }

    public synchronized void deleteTopic(String topicName) throws IOException {
        for (Integer partition : topicPartitions(topicName)) {
            PartitionLog removed = logs.remove(new TopicPartition(topicName, partition));
            removed.deleteAll();
        }
        deleteTopicDirectory(topicName);
    }

    /**
     * Closes a topic's logs and renames its directory to a reserved name so the
     * data is kept on disk but no longer served. Returns the new location.
     */
    public synchronized Path moveAside(String topicName) throws IOException {
        for (Integer partition : topicPartitions(topicName)) {
            logs.remove(new TopicPartition(topicName, partition)).close();
        }
        topicIds.remove(topicName);
        Path target = dataDirectory.resolve(RESERVED_PREFIX + "orphaned-" + topicName + "-" + System.currentTimeMillis());
        Files.move(dataDirectory.resolve(topicName), target);
        return target;
    }

    private void deleteTopicDirectory(String topicName) throws IOException {
        topicIds.remove(topicName);
        Path directory = dataDirectory.resolve(topicName);
        if (!Files.exists(directory)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(directory)) {
            for (Path path : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
        log.info("Deleted local data for topic {}", topicName);
    }

    private PartitionLog openLog(TopicPartition tp) throws IOException {
        PartitionLog partitionLog = new PartitionLog(partitionDirectory(tp), logConfig);
        logs.put(tp, partitionLog);
        return partitionLog;
    }

    private Path partitionDirectory(TopicPartition tp) {
        return dataDirectory.resolve(tp.topic()).resolve("partition-" + tp.partition());
    }

    private void writeTopicId(String topicName, String topicId) throws IOException {
        Path directory = dataDirectory.resolve(topicName);
        Files.createDirectories(directory);
        Files.writeString(directory.resolve(TOPIC_ID_FILE), topicId, StandardCharsets.UTF_8);
        topicIds.put(topicName, topicId);
    }

    // ------------------------------------------------------------------ recovery

    private void recoverExistingTopics() throws IOException {
        try (Stream<Path> topicDirectories = Files.list(dataDirectory)) {
            for (Path topicDirectory : topicDirectories.toList()) {
                String name = topicDirectory.getFileName().toString();
                if (!Files.isDirectory(topicDirectory) || name.startsWith(RESERVED_PREFIX)) {
                    continue;
                }
                try {
                    validateTopicName(name);
                } catch (IllegalArgumentException e) {
                    log.warn("Ignoring directory with invalid topic name: {}", topicDirectory);
                    continue;
                }
                recoverTopic(name, topicDirectory);
            }
        }
    }

    private void recoverTopic(String topicName, Path topicDirectory) throws IOException {
        Path idFile = topicDirectory.resolve(TOPIC_ID_FILE);
        if (Files.exists(idFile)) {
            String id = Files.readString(idFile, StandardCharsets.UTF_8).trim();
            if (!id.isEmpty()) {
                topicIds.put(topicName, id);
            }
        }

        List<Path> entries;
        try (Stream<Path> files = Files.list(topicDirectory)) {
            entries = files.toList();
        }

        for (Path entry : entries) {
            Matcher legacy = LEGACY_PARTITION_FILE.matcher(entry.getFileName().toString());
            if (legacy.matches() && Files.isRegularFile(entry)) {
                Path target = topicDirectory.resolve("partition-" + legacy.group(1));
                LegacyLogMigrator.migrate(entry, target, logConfig);
            }
        }

        try (Stream<Path> files = Files.list(topicDirectory)) {
            entries = files.toList();
        }
        int recovered = 0;
        for (Path entry : entries) {
            Matcher matcher = PARTITION_DIR.matcher(entry.getFileName().toString());
            if (matcher.matches() && Files.isDirectory(entry)) {
                TopicPartition tp = new TopicPartition(topicName, Integer.parseInt(matcher.group(1)));
                openLog(tp);
                recovered++;
            }
        }
        if (recovered > 0) {
            log.info("Recovered topic {} with {} local partition(s)", topicName, recovered);
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("Topic manager is closed");
        }
    }

    @Override
    public synchronized void close() throws IOException {
        IOException failure = null;
        for (PartitionLog partitionLog : logs.values()) {
            try {
                partitionLog.close();
            } catch (IOException e) {
                if (failure == null) {
                    failure = new IOException("Failed to close one or more partition logs");
                }
                failure.addSuppressed(e);
            }
        }
        logs.clear();
        closed = true;
        if (failure != null) {
            throw failure;
        }
    }
}
