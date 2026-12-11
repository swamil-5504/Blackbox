package org.blackbox.storage;

import java.io.IOException;

/** Thrown when bytes in a log segment do not form a valid record. */
public class CorruptRecordException extends IOException {
    public CorruptRecordException(String message) {
        super(message);
    }
}
