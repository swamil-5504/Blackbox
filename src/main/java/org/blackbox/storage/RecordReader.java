package org.blackbox.storage;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;

/**
 * Sequential, buffered reader over the records of one segment file.
 */
final class RecordReader {

    record Entry(long position, int sizeInBytes, LogRecord record) {
    }

    private final FileChannel channel;
    private final long end;
    private final int maxFrameBytes;

    private ByteBuffer buffer = ByteBuffer.allocate(64 * 1024);
    private long bufferStart;
    private int bufferLength;
    private long position;

    RecordReader(FileChannel channel, long start, long end, int maxRecordBytes) {
        this.channel = channel;
        this.end = end;
        this.position = start;
        this.bufferStart = start;
        this.maxFrameBytes = maxRecordBytes + RecordCodec.MIN_FRAME_BYTES;
    }

    long position() {
        return position;
    }

    /**
     * @return the next record, or {@code null} when the end has been reached
     * @throws CorruptRecordException when the bytes at the current position are not a valid record
     */
    Entry next() throws IOException {
        if (position >= end) {
            return null;
        }
        if (end - position < RecordCodec.LENGTH_FIELD_BYTES) {
            throw new CorruptRecordException("Truncated record length at " + position);
        }

        ensure(RecordCodec.LENGTH_FIELD_BYTES);
        int frameLength = buffer.getInt(relative(position));

        if (frameLength < RecordCodec.MIN_FRAME_BYTES || frameLength > maxFrameBytes) {
            throw new CorruptRecordException("Invalid record length " + frameLength + " at " + position);
        }
        if (end - position - RecordCodec.LENGTH_FIELD_BYTES < frameLength) {
            throw new CorruptRecordException("Incomplete record at " + position);
        }

        int total = RecordCodec.LENGTH_FIELD_BYTES + frameLength;
        ensure(total);
        ByteBuffer frame = buffer.slice(relative(position) + RecordCodec.LENGTH_FIELD_BYTES, frameLength);
        LogRecord record = RecordCodec.decode(frame);

        long recordPosition = position;
        position += total;
        return new Entry(recordPosition, total, record);
    }

    private int relative(long filePosition) {
        return (int) (filePosition - bufferStart);
    }

    private void ensure(int bytes) throws IOException {
        if (position >= bufferStart && position + bytes <= bufferStart + bufferLength) {
            return;
        }
        if (buffer.capacity() < bytes) {
            buffer = ByteBuffer.allocate(bytes);
        }
        buffer.clear();
        bufferStart = position;
        int toRead = (int) Math.min(buffer.capacity(), end - position);
        buffer.limit(toRead);
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, bufferStart + buffer.position());
            if (read < 0) {
                throw new EOFException("Unexpected end of segment");
            }
        }
        bufferLength = toRead;
    }
}
