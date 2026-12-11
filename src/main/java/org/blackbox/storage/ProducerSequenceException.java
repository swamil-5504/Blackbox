package org.blackbox.storage;

/** An idempotent producer sent a sequence number that skips ahead. */
public class ProducerSequenceException extends RuntimeException {
    public ProducerSequenceException(String message) {
        super(message);
    }
}
