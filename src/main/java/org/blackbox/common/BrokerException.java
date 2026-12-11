package org.blackbox.common;

import java.util.Map;

/** A failure with a protocol error code and optional structured details (for example the current leader). */
public class BrokerException extends RuntimeException {

    private final ErrorCode code;
    private final Map<String, Object> details;

    public BrokerException(ErrorCode code, String message) {
        this(code, message, Map.of());
    }

    public BrokerException(ErrorCode code, String message, Map<String, Object> details) {
        super(message);
        this.code = code;
        this.details = Map.copyOf(details);
    }

    public ErrorCode code() {
        return code;
    }

    public Map<String, Object> details() {
        return details;
    }
}
