package org.blackbox.common;

/** Error codes shared by the client protocol, the inter-broker protocol and the REST API. */
public enum ErrorCode {
    INVALID_REQUEST(false),
    UNKNOWN_TOPIC(false),
    UNKNOWN_PARTITION(false),
    TOPIC_ALREADY_EXISTS(false),
    INVALID_REPLICATION_FACTOR(false),
    NOT_LEADER(true),
    LEADER_NOT_AVAILABLE(true),
    NOT_ENOUGH_REPLICAS(true),
    QUORUM_UNAVAILABLE(true),
    REQUEST_TIMED_OUT(true),
    NOT_CONTROLLER(true),
    CONTROLLER_NOT_AVAILABLE(true),
    FENCED_LEADER_EPOCH(true),
    UNKNOWN_LEADER_EPOCH(true),
    NOT_REPLICA(false),
    OFFSET_OUT_OF_RANGE(false),
    OUT_OF_ORDER_SEQUENCE(false),
    UNKNOWN_MEMBER(false),
    GROUP_NOT_FOUND(false),
    BROKER_NOT_AVAILABLE(true),
    INTERNAL_ERROR(false);

    private final boolean retriable;

    ErrorCode(boolean retriable) {
        this.retriable = retriable;
    }

    /** Whether a client may succeed by refreshing metadata and retrying. */
    public boolean retriable() {
        return retriable;
    }
}
