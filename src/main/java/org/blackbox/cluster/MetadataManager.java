package org.blackbox.cluster;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;
import org.blackbox.events.EventLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * This broker's copy of the cluster metadata. Snapshots are persisted before
 * they become visible, applied only if they supersede the current one, and
 * delivered to listeners in order under the manager lock.
 */
public class MetadataManager {

    private static final Logger log = LoggerFactory.getLogger(MetadataManager.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    private final Path file;
    private final EventLog events;
    private final List<Consumer<ClusterMetadata>> listeners = new CopyOnWriteArrayList<>();
    private volatile ClusterMetadata current;

    public MetadataManager(Path file, EventLog events) {
        this.file = file;
        this.events = events;
        this.current = load();
    }

    private ClusterMetadata load() {
        if (file == null || !Files.exists(file)) {
            return ClusterMetadata.EMPTY;
        }
        try {
            ClusterMetadata loaded = JSON.readValue(file.toFile(), ClusterMetadata.class);
            log.info("Loaded cluster metadata version {} ({} topic(s))", loaded.version(), loaded.topics().size());
            return loaded;
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read cluster metadata " + file, e);
        }
    }

    public ClusterMetadata current() {
        return current;
    }

    public long version() {
        return current.version();
    }

    public void addListener(Consumer<ClusterMetadata> listener) {
        listeners.add(listener);
    }

    /**
     * Applies a snapshot if it supersedes the current one.
     *
     * @return whether the snapshot was applied
     */
    public synchronized boolean apply(ClusterMetadata incoming, String source) {
        if (!incoming.supersedes(current)) {
            return false;
        }
        persist(incoming);
        ClusterMetadata previous = current;
        current = incoming;
        log.debug("Applied metadata version {} from {} (was {})", incoming.version(), source, previous.version());
        if (events != null && previous.version() > 0 && incoming.version() > previous.version() + 1) {
            events.info(EventLog.Category.METADATA, "METADATA_CATCH_UP",
                    "Caught up cluster metadata from version " + previous.version()
                            + " to " + incoming.version() + " via " + source);
        }
        for (Consumer<ClusterMetadata> listener : listeners) {
            try {
                listener.accept(incoming);
            } catch (RuntimeException e) {
                log.error("Metadata listener failed for version {}", incoming.version(), e);
                if (events != null) {
                    events.error(EventLog.Category.METADATA, "METADATA_APPLY_FAILED",
                            "Applying metadata version " + incoming.version() + " failed: " + e.getMessage());
                }
            }
        }
        return true;
    }

    /** Re-delivers the current snapshot to listeners (used at startup). */
    public synchronized void replay() {
        for (Consumer<ClusterMetadata> listener : listeners) {
            listener.accept(current);
        }
    }

    public TopicMetadata requireTopic(String topic) {
        TopicMetadata metadata = current.topic(topic);
        if (metadata == null) {
            throw new BrokerException(ErrorCode.UNKNOWN_TOPIC, "Topic does not exist: " + topic);
        }
        return metadata;
    }

    public PartitionMetadata requirePartition(String topic, int partition) {
        PartitionMetadata metadata = requireTopic(topic).partition(partition);
        if (metadata == null) {
            throw new BrokerException(ErrorCode.UNKNOWN_PARTITION, "Invalid partition number: " + partition);
        }
        return metadata;
    }

    /** Partition count of a topic; throws {@link IllegalArgumentException} for unknown topics. */
    public int partitionCount(String topic) {
        TopicMetadata metadata = current.topic(topic);
        if (metadata == null) {
            throw new IllegalArgumentException("Topic does not exist: " + topic);
        }
        return metadata.partitions().size();
    }

    private void persist(ClusterMetadata metadata) {
        if (file == null) {
            return;
        }
        try {
            Files.createDirectories(file.getParent());
            Path temp = file.resolveSibling(file.getFileName() + ".tmp");
            JSON.writerWithDefaultPrettyPrinter().writeValue(temp.toFile(), metadata);
            Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot persist cluster metadata", e);
        }
    }
}
