package org.blackbox.message;

import java.util.Objects;

/**
 * Immutable message payload. The key is optional: a {@code null} key means the
 * message is not associated with a partitioning key.
 */
public record Message(
        String key,
        String value,
        long timestamp
) {

    public Message {
        Objects.requireNonNull(value, "Message value cannot be null");
    }

    public static Message create(String key, String value) {
        return new Message(
                key,
                value,
                System.currentTimeMillis()
        );
    }
}
