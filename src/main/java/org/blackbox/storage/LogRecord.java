package org.blackbox.storage;

import org.blackbox.message.Message;

/**
 * A record as stored in a partition log.
 *
 * @param offset      position of the record in the partition
 * @param timestamp   producer (or broker) timestamp in epoch milliseconds
 * @param leaderEpoch leader epoch in which the record was first appended
 * @param producerId  idempotent producer ID, or {@code null}
 * @param sequence    producer sequence number, or {@link #NO_SEQUENCE}
 * @param key         optional message key
 * @param value       message value
 */
public record LogRecord(
        long offset,
        long timestamp,
        int leaderEpoch,
        String producerId,
        long sequence,
        String key,
        String value
) {

    public static final long NO_SEQUENCE = -1L;

    public LogRecord {
        if (value == null) {
            throw new IllegalArgumentException("Record value cannot be null");
        }
    }

    public Message toMessage() {
        return new Message(key, value, timestamp);
    }
}
