package org.blackbox.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Segmented, append-only partition log.
 *
 * <ul>
 *     <li>Records live in segment files named after their base offset; the
 *     active (last) segment rolls once it reaches {@link LogConfig#segmentBytes()}.</li>
 *     <li>Every segment has a sparse offset index used to seek before scanning.</li>
 *     <li>Every record carries a CRC32C. After an unclean shutdown each segment is
 *     scanned and truncated at the first invalid record, so valid records that
 *     precede a torn write are preserved.</li>
 *     <li>A leader-epoch cache (epoch to first offset) supports follower
 *     truncation after a leader change.</li>
 *     <li>Producer state (last sequence per producer ID) is rebuilt from the
 *     records and is used to drop duplicate retries.</li>
 * </ul>
 *
 * All public methods are synchronized; a log is safe to share between threads.
 */
public final class PartitionLog implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(PartitionLog.class);
    private static final Pattern SEGMENT_FILE = Pattern.compile("(\\d{20})\\.log");
    private static final String CLEAN_SHUTDOWN_FILE = "log-state.json";
    private static final int MAX_TRACKED_PRODUCERS = 10_000;
    private static final ObjectMapper JSON = new ObjectMapper();

    public record AppendResult(long offset, boolean duplicate) {
    }

    public record EpochEndOffset(int epoch, long endOffset) {
        public static final EpochEndOffset UNDEFINED = new EpochEndOffset(-1, -1);
    }

    public record RecoveryReport(boolean cleanShutdown, int segments, int records, long truncatedBytes) {
    }

    record ProducerEntry(long lastSequence, long lastOffset) {
    }

    /** Snapshot written on clean close so the next start can skip a full scan. */
    record CleanState(
            List<SegmentState> segments,
            Map<Integer, Long> epochs,
            Map<String, ProducerEntry> producers
    ) {
    }

    record SegmentState(long baseOffset, long size, long nextOffset, long maxTimestamp) {
    }

    private final Path directory;
    private final LogConfig config;
    private final TreeMap<Long, LogSegment> segments = new TreeMap<>();
    private final TreeMap<Integer, Long> epochStartOffsets = new TreeMap<>();
    private final Map<String, ProducerEntry> producers = new LinkedHashMap<>(16, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, ProducerEntry> eldest) {
            return size() > MAX_TRACKED_PRODUCERS;
        }
    };
    private final RecoveryReport recoveryReport;
    private boolean closed;

    public PartitionLog(Path directory, LogConfig config) throws IOException {
        this.directory = directory;
        this.config = config;
        Files.createDirectories(directory);
        this.recoveryReport = load();
        if (recoveryReport.truncatedBytes() > 0) {
            log.warn("Recovered {}: truncated {} invalid trailing byte(s)", directory, recoveryReport.truncatedBytes());
        }
    }

    // ------------------------------------------------------------------ loading

    private RecoveryReport load() throws IOException {
        List<Long> baseOffsets = new ArrayList<>();
        try (Stream<Path> files = Files.list(directory)) {
            for (Path file : files.toList()) {
                Matcher matcher = SEGMENT_FILE.matcher(file.getFileName().toString());
                if (matcher.matches()) {
                    baseOffsets.add(Long.parseLong(matcher.group(1)));
                }
            }
        }
        baseOffsets.sort(Long::compare);

        Path cleanFile = directory.resolve(CLEAN_SHUTDOWN_FILE);
        CleanState clean = readCleanState(cleanFile);
        // From now on a crash must trigger a full recovery.
        Files.deleteIfExists(cleanFile);

        if (clean != null && loadClean(clean, baseOffsets)) {
            return new RecoveryReport(true, segments.size(), -1, 0);
        }
        closeSegments();
        epochStartOffsets.clear();
        producers.clear();

        int records = 0;
        long truncated = 0;
        for (long base : baseOffsets) {
            LogSegment segment = LogSegment.openForRecovery(directory, base, config);
            LogSegment.RecoveryResult result = segment.recover(this::trackRecord);
            if (result.truncatedBytes() > 0) {
                log.warn("Segment {} in {}: {} ({} byte(s) truncated)",
                        base, directory, result.reason(), result.truncatedBytes());
            }
            records += result.records();
            truncated += result.truncatedBytes();
            segments.put(base, segment);
        }
        if (segments.isEmpty()) {
            segments.put(0L, LogSegment.create(directory, 0L, config));
        }
        return new RecoveryReport(false, segments.size(), records, truncated);
    }

    private CleanState readCleanState(Path file) {
        if (!Files.exists(file)) {
            return null;
        }
        try {
            return JSON.readValue(file.toFile(), CleanState.class);
        } catch (IOException e) {
            log.warn("Ignoring unreadable clean-shutdown state in {}: {}", directory, e.getMessage());
            return null;
        }
    }

    private boolean loadClean(CleanState clean, List<Long> baseOffsets) throws IOException {
        if (clean.segments() == null || clean.segments().size() != baseOffsets.size()) {
            return false;
        }
        for (int i = 0; i < baseOffsets.size(); i++) {
            SegmentState state = clean.segments().get(i);
            if (state.baseOffset() != baseOffsets.get(i)) {
                return false;
            }
            LogSegment segment = LogSegment.openClean(
                    directory, state.baseOffset(), config, state.size(), state.nextOffset(), state.maxTimestamp()
            );
            if (segment == null) {
                return false;
            }
            segments.put(state.baseOffset(), segment);
        }
        if (segments.isEmpty()) {
            return false;
        }
        if (clean.epochs() != null) {
            epochStartOffsets.putAll(clean.epochs());
        }
        if (clean.producers() != null) {
            producers.putAll(clean.producers());
        }
        return true;
    }

    private void trackRecord(LogRecord record) {
        Map.Entry<Integer, Long> latest = epochStartOffsets.lastEntry();
        if (latest == null || record.leaderEpoch() > latest.getKey()) {
            epochStartOffsets.put(record.leaderEpoch(), record.offset());
        }
        if (record.producerId() != null && record.sequence() != LogRecord.NO_SEQUENCE) {
            producers.remove(record.producerId());
            producers.put(record.producerId(), new ProducerEntry(record.sequence(), record.offset()));
        }
    }

    // ------------------------------------------------------------------ appends

    /**
     * Appends a record as partition leader, assigning the next offset.
     * Retries from an idempotent producer (same producer ID and a sequence
     * that was already written) are not written again.
     *
     * @throws ProducerSequenceException if the sequence skips ahead
     */
    public synchronized AppendResult appendAsLeader(
            String key,
            String value,
            long timestamp,
            int leaderEpoch,
            String producerId,
            long sequence
    ) throws IOException {
        ensureOpen();
        if (producerId != null && sequence != LogRecord.NO_SEQUENCE) {
            ProducerEntry entry = producers.get(producerId);
            if (entry != null) {
                if (sequence <= entry.lastSequence()) {
                    long offset = sequence == entry.lastSequence() ? entry.lastOffset() : -1;
                    return new AppendResult(offset, true);
                }
                if (sequence != entry.lastSequence() + 1) {
                    throw new ProducerSequenceException(
                            "Out-of-order sequence " + sequence + " for producer " + producerId
                                    + "; expected " + (entry.lastSequence() + 1)
                    );
                }
            }
        }
        Integer latestEpoch = epochStartOffsets.isEmpty() ? null : epochStartOffsets.lastKey();
        if (latestEpoch != null && leaderEpoch < latestEpoch) {
            throw new IllegalStateException(
                    "Stale leader epoch " + leaderEpoch + " (log is at epoch " + latestEpoch + ")"
            );
        }

        long offset = logEndOffset();
        LogRecord record = new LogRecord(
                offset,
                timestamp,
                leaderEpoch,
                producerId,
                producerId == null ? LogRecord.NO_SEQUENCE : sequence,
                key,
                value
        );
        appendRecord(record);
        return new AppendResult(offset, false);
    }

    /**
     * Appends records copied from the leader, keeping their offsets. Records
     * below the local end offset are skipped, so replaying a fetch response
     * never writes a duplicate.
     *
     * @return number of records written
     */
    public synchronized int appendAsFollower(List<LogRecord> records) throws IOException {
        ensureOpen();
        int written = 0;
        for (LogRecord record : records) {
            long end = logEndOffset();
            if (record.offset() < end) {
                continue;
            }
            if (record.offset() != end) {
                throw new IllegalStateException(
                        "Gap in replicated records: got offset " + record.offset() + ", expected " + end
                );
            }
            appendRecord(record);
            written++;
        }
        return written;
    }

    private void appendRecord(LogRecord record) throws IOException {
        LogSegment active = segments.lastEntry().getValue();
        if (active.size() >= config.segmentBytes() && !active.isEmpty()) {
            active.flush();
            active = LogSegment.create(directory, record.offset(), config);
            segments.put(record.offset(), active);
        }
        active.append(record);
        trackRecord(record);
    }

    // ------------------------------------------------------------------ reads

    /**
     * Reads up to {@code maxRecords} records starting at {@code offset} and
     * stopping before {@code maxOffsetExclusive}. Offsets below the log start
     * are served from the log start.
     */
    public synchronized List<LogRecord> read(
            long offset,
            long maxOffsetExclusive,
            int maxRecords,
            long maxBytes
    ) throws IOException {
        ensureOpen();
        if (maxRecords <= 0) {
            throw new IllegalArgumentException("maxRecords must be positive");
        }
        long start = Math.max(offset, logStartOffset());
        List<LogRecord> result = new ArrayList<>();
        Long segmentBase = segments.floorKey(start);
        if (segmentBase == null) {
            segmentBase = segments.firstKey();
        }
        long bytes = 0;
        for (LogSegment segment : segments.tailMap(segmentBase, true).values()) {
            if (result.size() >= maxRecords || bytes >= maxBytes) {
                break;
            }
            List<LogRecord> part = segment.read(
                    start,
                    maxOffsetExclusive,
                    maxRecords - result.size(),
                    Math.max(1, maxBytes - bytes)
            );
            for (LogRecord record : part) {
                bytes += record.value().length() + (record.key() == null ? 0 : record.key().length());
            }
            result.addAll(part);
            if (!part.isEmpty()) {
                start = part.getLast().offset() + 1;
            }
        }
        return result;
    }

    public synchronized long logEndOffset() {
        return segments.lastEntry().getValue().nextOffset();
    }

    public synchronized long logStartOffset() {
        return segments.firstKey();
    }

    public synchronized long sizeInBytes() {
        long total = 0;
        for (LogSegment segment : segments.values()) {
            total += segment.size();
        }
        return total;
    }

    public synchronized int segmentCount() {
        return segments.size();
    }

    public RecoveryReport recoveryReport() {
        return recoveryReport;
    }

    // ------------------------------------------------------------------ epochs

    public synchronized int latestEpoch() {
        return epochStartOffsets.isEmpty() ? -1 : epochStartOffsets.lastKey();
    }

    /**
     * Returns the largest epoch {@code <= requestedEpoch} together with the end
     * offset of that epoch (start of the next known epoch, or the log end).
     */
    public synchronized EpochEndOffset endOffsetForEpoch(int requestedEpoch) {
        Map.Entry<Integer, Long> floor = epochStartOffsets.floorEntry(requestedEpoch);
        if (floor == null) {
            return EpochEndOffset.UNDEFINED;
        }
        Map.Entry<Integer, Long> next = epochStartOffsets.higherEntry(requestedEpoch);
        long end = next == null ? logEndOffset() : next.getValue();
        return new EpochEndOffset(floor.getKey(), end);
    }

    // ------------------------------------------------------------------ truncation & retention

    /** Removes all records with offset {@code >= offset}. */
    public synchronized void truncateTo(long offset) throws IOException {
        ensureOpen();
        if (offset >= logEndOffset()) {
            return;
        }
        if (offset <= logStartOffset()) {
            truncateFullyAndStartAt(offset);
            return;
        }
        Iterator<Map.Entry<Long, LogSegment>> iterator = segments.descendingMap().entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Long, LogSegment> entry = iterator.next();
            if (entry.getKey() >= offset && segments.size() > 1) {
                entry.getValue().delete();
                iterator.remove();
            } else {
                entry.getValue().truncateTo(offset);
                break;
            }
        }
        epochStartOffsets.entrySet().removeIf(e -> e.getValue() >= offset);
        rebuildProducerState();
    }

    /** Deletes every record and restarts the log at {@code offset}. */
    public synchronized void truncateFullyAndStartAt(long offset) throws IOException {
        ensureOpen();
        closeAndDeleteSegments();
        epochStartOffsets.clear();
        producers.clear();
        segments.put(offset, LogSegment.create(directory, offset, config));
    }

    /**
     * Deletes closed segments that are past retention. Only segments whose
     * records all lie below {@code maxDeletableOffset} (normally the high
     * watermark) are eligible, and the active segment is never deleted.
     *
     * @return number of segments deleted
     */
    public synchronized int deleteExpiredSegments(long nowMillis, long maxDeletableOffset) throws IOException {
        ensureOpen();
        int deleted = 0;
        long total = sizeInBytes();
        while (segments.size() > 1) {
            LogSegment oldest = segments.firstEntry().getValue();
            if (oldest.nextOffset() > maxDeletableOffset) {
                break;
            }
            boolean expiredByTime = config.retentionMs() >= 0
                    && oldest.maxTimestamp() >= 0
                    && nowMillis - oldest.maxTimestamp() > config.retentionMs();
            boolean expiredBySize = config.retentionBytes() >= 0
                    && total > config.retentionBytes();
            if (!expiredByTime && !expiredBySize) {
                break;
            }
            total -= oldest.size();
            oldest.delete();
            segments.pollFirstEntry();
            deleted++;
        }
        if (deleted > 0) {
            long start = logStartOffset();
            Integer coveringEpoch = null;
            for (Map.Entry<Integer, Long> e : epochStartOffsets.entrySet()) {
                if (e.getValue() <= start) {
                    coveringEpoch = e.getKey();
                }
            }
            if (coveringEpoch != null) {
                // Keep the epoch that covers the new start offset, starting at that offset.
                epochStartOffsets.headMap(coveringEpoch, true).clear();
                epochStartOffsets.put(coveringEpoch, start);
            }
        }
        return deleted;
    }

    private void rebuildProducerState() throws IOException {
        producers.clear();
        for (LogSegment segment : segments.values()) {
            segment.forEach(record -> {
                if (record.producerId() != null && record.sequence() != LogRecord.NO_SEQUENCE) {
                    producers.remove(record.producerId());
                    producers.put(record.producerId(), new ProducerEntry(record.sequence(), record.offset()));
                }
            });
        }
    }

    // ------------------------------------------------------------------ lifecycle

    public synchronized void flush() throws IOException {
        if (!closed) {
            segments.lastEntry().getValue().flush();
        }
    }

    public Path directory() {
        return directory;
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        IOException failure = null;
        try {
            List<SegmentState> states = new ArrayList<>();
            for (LogSegment segment : segments.values()) {
                segment.flush();
                states.add(new SegmentState(
                        segment.baseOffset(), segment.size(), segment.nextOffset(), segment.maxTimestamp()
                ));
            }
            CleanState state = new CleanState(states, Map.copyOf(epochStartOffsets), new LinkedHashMap<>(producers));
            Path temp = directory.resolve(CLEAN_SHUTDOWN_FILE + ".tmp");
            JSON.writeValue(temp.toFile(), state);
            Files.move(temp, directory.resolve(CLEAN_SHUTDOWN_FILE),
                    StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            failure = e;
        }
        try {
            closeSegments();
        } catch (IOException e) {
            if (failure == null) {
                failure = e;
            } else {
                failure.addSuppressed(e);
            }
        }
        closed = true;
        if (failure != null) {
            throw failure;
        }
    }

    /** Closes the log and removes its directory. */
    public synchronized void deleteAll() throws IOException {
        closeAndDeleteSegments();
        closed = true;
        if (Files.exists(directory)) {
            try (Stream<Path> files = Files.list(directory)) {
                for (Path file : files.toList()) {
                    Files.deleteIfExists(file);
                }
            }
            Files.deleteIfExists(directory);
        }
    }

    private void closeSegments() throws IOException {
        IOException failure = null;
        for (LogSegment segment : segments.values()) {
            try {
                segment.close();
            } catch (IOException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        segments.clear();
        if (failure != null) {
            throw failure;
        }
    }

    private void closeAndDeleteSegments() throws IOException {
        for (LogSegment segment : segments.values()) {
            segment.delete();
        }
        segments.clear();
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("Partition log is closed: " + directory);
        }
    }
}
