package org.blackbox.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * One segment of a partition log: a {@code <baseOffset>.log} file with
 * strictly sequential records and its {@code <baseOffset>.index} file.
 */
final class LogSegment implements AutoCloseable {

    record RecoveryResult(int records, long truncatedBytes, String reason) {
    }

    private final long baseOffset;
    private final Path logFile;
    private final Path indexFile;
    private final LogConfig config;
    private final FileChannel channel;
    private final OffsetIndex index;

    private long size;
    private long nextOffset;
    private long maxTimestamp = -1;
    private long bytesSinceIndexEntry;

    private LogSegment(Path directory, long baseOffset, LogConfig config) throws IOException {
        this.baseOffset = baseOffset;
        this.config = config;
        this.logFile = directory.resolve(fileName(baseOffset, ".log"));
        this.indexFile = directory.resolve(fileName(baseOffset, ".index"));
        this.channel = FileChannel.open(
                logFile,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );
        this.index = OffsetIndex.open(indexFile, baseOffset);
        this.size = channel.size();
        this.nextOffset = baseOffset;
    }

    static String fileName(long baseOffset, String suffix) {
        return String.format("%020d%s", baseOffset, suffix);
    }

    static LogSegment create(Path directory, long baseOffset, LogConfig config) throws IOException {
        LogSegment segment = new LogSegment(directory, baseOffset, config);
        if (segment.size != 0) {
            segment.close();
            throw new IOException("Segment already exists: " + segment.logFile);
        }
        segment.index.reset();
        return segment;
    }

    /** Opens a segment that will be validated by {@link #recover(Consumer)}. */
    static LogSegment openForRecovery(Path directory, long baseOffset, LogConfig config) throws IOException {
        return new LogSegment(directory, baseOffset, config);
    }

    /**
     * Opens a segment that was closed cleanly, trusting the stored index and the
     * supplied summary. Returns {@code null} if the files disagree with the summary.
     */
    static LogSegment openClean(
            Path directory,
            long baseOffset,
            LogConfig config,
            long expectedSize,
            long nextOffset,
            long maxTimestamp
    ) throws IOException {
        LogSegment segment = new LogSegment(directory, baseOffset, config);
        if (segment.size != expectedSize || !segment.index.isConsistentWith(Math.max(1, expectedSize))) {
            segment.close();
            return null;
        }
        segment.nextOffset = nextOffset;
        segment.maxTimestamp = maxTimestamp;
        segment.bytesSinceIndexEntry = 0;
        return segment;
    }

    /**
     * Validates every record, truncating the file at the first invalid one and
     * rebuilding the index.
     */
    RecoveryResult recover(Consumer<LogRecord> visitor) throws IOException {
        index.reset();
        nextOffset = baseOffset;
        maxTimestamp = -1;
        bytesSinceIndexEntry = 0;

        long fileSize = channel.size();
        RecordReader reader = new RecordReader(channel, 0, fileSize, config.maxRecordBytes());
        int records = 0;
        String reason = null;

        while (true) {
            RecordReader.Entry entry;
            try {
                entry = reader.next();
            } catch (CorruptRecordException e) {
                reason = e.getMessage();
                break;
            }
            if (entry == null) {
                break;
            }
            LogRecord record = entry.record();
            if (record.offset() != nextOffset) {
                reason = "Unexpected offset " + record.offset() + ", expected " + nextOffset;
                break;
            }
            trackAppended(record, entry.position(), entry.sizeInBytes());
            records++;
            if (visitor != null) {
                visitor.accept(record);
            }
        }

        long validBytes = reader.position();
        long truncated = fileSize - validBytes;
        if (truncated > 0) {
            channel.truncate(validBytes);
            channel.force(true);
        }
        size = validBytes;
        return new RecoveryResult(records, truncated, reason);
    }

    /** Scans the records without modifying anything. */
    void forEach(Consumer<LogRecord> visitor) throws IOException {
        RecordReader reader = new RecordReader(channel, 0, size, config.maxRecordBytes());
        RecordReader.Entry entry;
        while ((entry = reader.next()) != null) {
            visitor.accept(entry.record());
        }
    }

    void append(LogRecord record) throws IOException {
        if (record.offset() != nextOffset) {
            throw new IllegalStateException(
                    "Out-of-order append: offset " + record.offset() + ", expected " + nextOffset
            );
        }
        ByteBuffer encoded = RecordCodec.encode(record);
        int recordBytes = encoded.remaining();
        if (recordBytes - RecordCodec.MIN_FRAME_BYTES > config.maxRecordBytes()) {
            throw new IllegalArgumentException(
                    "Record of " + recordBytes + " bytes exceeds the maximum of " + config.maxRecordBytes()
            );
        }
        long position = size;
        long writePosition = position;
        while (encoded.hasRemaining()) {
            int written = channel.write(encoded, writePosition);
            if (written <= 0) {
                throw new IOException("Unable to write log record");
            }
            writePosition += written;
        }
        if (config.fsyncOnAppend()) {
            channel.force(false);
        }
        size = writePosition;
        trackAppended(record, position, recordBytes);
    }

    private void trackAppended(LogRecord record, long position, int recordBytes) throws IOException {
        if (index.entries() == 0 || bytesSinceIndexEntry >= config.indexIntervalBytes()) {
            index.append(record.offset(), position);
            bytesSinceIndexEntry = 0;
        }
        bytesSinceIndexEntry += recordBytes;
        if (position + recordBytes > size) {
            size = position + recordBytes;
        }
        nextOffset = record.offset() + 1;
        maxTimestamp = Math.max(maxTimestamp, record.timestamp());
    }

    /**
     * Reads records with {@code startOffset <= offset < maxOffsetExclusive}.
     */
    List<LogRecord> read(long startOffset, long maxOffsetExclusive, int maxRecords, long maxBytes)
            throws IOException {
        List<LogRecord> result = new ArrayList<>();
        if (startOffset >= nextOffset || startOffset >= maxOffsetExclusive) {
            return result;
        }
        long position = startOffset <= baseOffset ? 0 : index.lookup(startOffset);
        RecordReader reader = new RecordReader(channel, position, size, config.maxRecordBytes());
        long bytes = 0;
        RecordReader.Entry entry;
        while (result.size() < maxRecords && (entry = reader.next()) != null) {
            LogRecord record = entry.record();
            if (record.offset() >= maxOffsetExclusive) {
                break;
            }
            if (record.offset() < startOffset) {
                continue;
            }
            // Always return at least one record so a large record cannot stall a reader.
            if (!result.isEmpty() && bytes + entry.sizeInBytes() > maxBytes) {
                break;
            }
            bytes += entry.sizeInBytes();
            result.add(record);
        }
        return result;
    }

    /** Removes every record with an offset of at least {@code offset}. */
    void truncateTo(long offset) throws IOException {
        if (offset >= nextOffset) {
            return;
        }
        long position = 0;
        if (offset > baseOffset) {
            RecordReader reader = new RecordReader(channel, index.lookup(offset), size, config.maxRecordBytes());
            RecordReader.Entry entry;
            position = size;
            while ((entry = reader.next()) != null) {
                if (entry.record().offset() >= offset) {
                    position = entry.position();
                    break;
                }
            }
        }
        channel.truncate(position);
        channel.force(true);
        size = position;
        recover(null);
    }

    long baseOffset() {
        return baseOffset;
    }

    long nextOffset() {
        return nextOffset;
    }

    long size() {
        return size;
    }

    long maxTimestamp() {
        return maxTimestamp;
    }

    boolean isEmpty() {
        return nextOffset == baseOffset;
    }

    void flush() throws IOException {
        channel.force(true);
        index.flush();
    }

    @Override
    public void close() throws IOException {
        try {
            channel.close();
        } finally {
            index.close();
        }
    }

    void delete() throws IOException {
        close();
        Files.deleteIfExists(logFile);
        Files.deleteIfExists(indexFile);
    }
}
