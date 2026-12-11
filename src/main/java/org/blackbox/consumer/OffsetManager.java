package org.blackbox.consumer;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * Persists committed consumer-group offsets, one JSON file per group
 * ({@code {"topic": {"partition": nextOffset}}}). Writes go to a temporary
 * file that is atomically moved into place, so a crash never leaves a
 * half-written offset file. Offsets are cached in memory after first use.
 */
public class OffsetManager {

    private static final String NAME_PATTERN = "[a-zA-Z0-9._-]+";

    private final Path offsetDirectory;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Map<String, Map<String, Map<Integer, Long>>> cache = new HashMap<>();

    public OffsetManager(Path offsetDirectory) throws IOException {
        this.offsetDirectory = offsetDirectory;
        Files.createDirectories(offsetDirectory);
    }

    private Path getOffsetFile(String groupId) {
        return offsetDirectory.resolve(groupId + ".json");
    }

    public synchronized void commitOffset(String groupId, String topicName, int partition, long nextOffset)
            throws IOException {
        validate(groupId, topicName);
        if (partition < 0 || nextOffset < 0) {
            throw new IllegalArgumentException("Invalid partition or offset");
        }
        Map<String, Map<Integer, Long>> offsets = load(groupId);
        Map<String, Map<Integer, Long>> updated = deepCopy(offsets);
        updated.computeIfAbsent(topicName, k -> new TreeMap<>()).put(partition, nextOffset);

        Path file = getOffsetFile(groupId);
        Path temp = offsetDirectory.resolve(groupId + ".json.tmp");
        objectMapper.writerWithDefaultPrettyPrinter().writeValue(temp.toFile(), updated);
        Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        cache.put(groupId, updated);
    }

    public synchronized long getCommittedOffset(String groupId, String topicName, int partition)
            throws IOException {
        validate(groupId, topicName);
        if (partition < 0) {
            throw new IllegalArgumentException("Invalid partition");
        }
        return load(groupId).getOrDefault(topicName, Map.of()).getOrDefault(partition, 0L);
    }

    /** Returns {@code topic -> partition -> committed next offset} for a group. */
    public synchronized Map<String, Map<Integer, Long>> getGroupOffsets(String groupId) throws IOException {
        if (groupId == null || !groupId.matches(NAME_PATTERN)) {
            throw new IllegalArgumentException("Invalid group ID");
        }
        return deepCopy(load(groupId));
    }

    /** Whether the group has a committed offset for the partition. */
    public synchronized boolean hasCommittedOffset(String groupId, String topicName, int partition)
            throws IOException {
        validate(groupId, topicName);
        return load(groupId).getOrDefault(topicName, Map.of()).containsKey(partition);
    }

    private Map<String, Map<Integer, Long>> load(String groupId) throws IOException {
        Map<String, Map<Integer, Long>> cached = cache.get(groupId);
        if (cached != null) {
            return cached;
        }
        Path file = getOffsetFile(groupId);
        Map<String, Map<Integer, Long>> offsets = Files.exists(file)
                ? objectMapper.readValue(file.toFile(), new TypeReference<>() {
                })
                : new HashMap<>();
        cache.put(groupId, offsets);
        return offsets;
    }

    private static Map<String, Map<Integer, Long>> deepCopy(Map<String, Map<Integer, Long>> source) {
        Map<String, Map<Integer, Long>> copy = new TreeMap<>();
        source.forEach((topic, partitions) -> copy.put(topic, new TreeMap<>(partitions)));
        return copy;
    }

    private static void validate(String groupId, String topicName) {
        if (groupId == null || !groupId.matches(NAME_PATTERN)) {
            throw new IllegalArgumentException("Invalid group ID");
        }
        if (topicName == null || !topicName.matches(NAME_PATTERN)) {
            throw new IllegalArgumentException("Invalid topic name");
        }
    }
}
