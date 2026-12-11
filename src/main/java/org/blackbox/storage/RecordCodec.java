package org.blackbox.storage;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32C;

/**
 * Binary record format (big-endian):
 *
 * <pre>
 * int    length        bytes that follow this field (crc + body)
 * int    crc32c        checksum of the body
 * --- body ---
 * byte   magic         format version (1)
 * long   offset
 * long   timestamp
 * int    leaderEpoch
 * long   sequence      -1 when not idempotent
 * short  producerIdLen -1 when absent
 * bytes  producerId
 * int    keyLen        -1 for a null key
 * bytes  key
 * int    valueLen
 * bytes  value
 * </pre>
 *
 * The checksum lets recovery distinguish a fully written record from a torn
 * or corrupted one.
 */
final class RecordCodec {

    static final byte MAGIC = 1;
    static final int LENGTH_FIELD_BYTES = Integer.BYTES;
    /** crc + magic + offset + timestamp + epoch + sequence + pidLen + keyLen + valueLen. */
    static final int MIN_FRAME_BYTES = 4 + 1 + 8 + 8 + 4 + 8 + 2 + 4 + 4;

    private RecordCodec() {
    }

    static ByteBuffer encode(LogRecord record) {
        byte[] pid = record.producerId() == null
                ? null
                : record.producerId().getBytes(StandardCharsets.UTF_8);
        byte[] key = record.key() == null
                ? null
                : record.key().getBytes(StandardCharsets.UTF_8);
        byte[] value = record.value().getBytes(StandardCharsets.UTF_8);

        if (pid != null && pid.length > Short.MAX_VALUE) {
            throw new IllegalArgumentException("Producer ID is too long");
        }

        int frame = MIN_FRAME_BYTES
                + (pid == null ? 0 : pid.length)
                + (key == null ? 0 : key.length)
                + value.length;

        ByteBuffer buffer = ByteBuffer.allocate(LENGTH_FIELD_BYTES + frame);
        buffer.putInt(frame);
        buffer.putInt(0); // checksum placeholder

        int bodyStart = buffer.position();
        buffer.put(MAGIC);
        buffer.putLong(record.offset());
        buffer.putLong(record.timestamp());
        buffer.putInt(record.leaderEpoch());
        buffer.putLong(record.sequence());
        if (pid == null) {
            buffer.putShort((short) -1);
        } else {
            buffer.putShort((short) pid.length);
            buffer.put(pid);
        }
        if (key == null) {
            buffer.putInt(-1);
        } else {
            buffer.putInt(key.length);
            buffer.put(key);
        }
        buffer.putInt(value.length);
        buffer.put(value);

        CRC32C crc = new CRC32C();
        crc.update(buffer.array(), bodyStart, buffer.position() - bodyStart);
        buffer.putInt(LENGTH_FIELD_BYTES, (int) crc.getValue());

        buffer.flip();
        return buffer;
    }

    /**
     * Decodes a frame (everything after the length field).
     */
    static LogRecord decode(ByteBuffer frame) throws CorruptRecordException {
        if (frame.remaining() < MIN_FRAME_BYTES) {
            throw new CorruptRecordException("Record frame too short");
        }

        int storedCrc = frame.getInt();
        CRC32C crc = new CRC32C();
        crc.update(frame.duplicate());
        if ((int) crc.getValue() != storedCrc) {
            throw new CorruptRecordException("Record checksum mismatch");
        }

        byte magic = frame.get();
        if (magic != MAGIC) {
            throw new CorruptRecordException("Unknown record format " + magic);
        }

        long offset = frame.getLong();
        long timestamp = frame.getLong();
        int epoch = frame.getInt();
        long sequence = frame.getLong();
        String producerId = readShortString(frame);
        String key = readString(frame);
        String value = readString(frame);

        if (value == null) {
            throw new CorruptRecordException("Record value missing");
        }
        if (frame.hasRemaining()) {
            throw new CorruptRecordException("Trailing bytes in record");
        }

        return new LogRecord(offset, timestamp, epoch, producerId, sequence, key, value);
    }

    private static String readShortString(ByteBuffer frame) throws CorruptRecordException {
        int length = frame.getShort();
        return readBytes(frame, length);
    }

    private static String readString(ByteBuffer frame) throws CorruptRecordException {
        if (frame.remaining() < Integer.BYTES) {
            throw new CorruptRecordException("Truncated length field");
        }
        return readBytes(frame, frame.getInt());
    }

    private static String readBytes(ByteBuffer frame, int length) throws CorruptRecordException {
        if (length == -1) {
            return null;
        }
        if (length < 0 || length > frame.remaining()) {
            throw new CorruptRecordException("Invalid field length " + length);
        }
        byte[] bytes = new byte[length];
        frame.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
