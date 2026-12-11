package org.blackbox.storage;

/**
 * Storage settings for partition logs.
 *
 * @param segmentBytes       roll to a new segment once the active one reaches this size
 * @param indexIntervalBytes add a sparse index entry after this many bytes
 * @param maxRecordBytes     upper bound for a single encoded record
 * @param retentionMs        delete closed segments older than this; {@code -1} disables
 * @param retentionBytes     delete closed segments while the log exceeds this size; {@code -1} disables
 * @param fsyncOnAppend      force every append to disk (slow, maximally durable)
 */
public record LogConfig(
        int segmentBytes,
        int indexIntervalBytes,
        int maxRecordBytes,
        long retentionMs,
        long retentionBytes,
        boolean fsyncOnAppend
) {

    public static final LogConfig DEFAULT = new LogConfig(
            1024 * 1024,
            4096,
            1024 * 1024,
            7L * 24 * 60 * 60 * 1000,
            -1,
            false
    );

    public LogConfig {
        if (segmentBytes < 1024) {
            throw new IllegalArgumentException("segmentBytes must be at least 1024");
        }
        if (indexIntervalBytes < 1) {
            throw new IllegalArgumentException("indexIntervalBytes must be positive");
        }
        if (maxRecordBytes < 64) {
            throw new IllegalArgumentException("maxRecordBytes must be at least 64");
        }
    }
}
