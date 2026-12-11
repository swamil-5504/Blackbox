package org.blackbox.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;

/**
 * Sparse offset index for one segment. Each 8-byte entry maps a relative
 * offset (offset - baseOffset) to the byte position of that record in the
 * segment file. Lookups binary-search the in-memory copy; the file allows the
 * index to be reused after a clean restart.
 */
final class OffsetIndex implements AutoCloseable {

    private static final int ENTRY_BYTES = 8;

    private final Path file;
    private final long baseOffset;
    private final FileChannel channel;

    private int[] relativeOffsets = new int[64];
    private int[] positions = new int[64];
    private int size;

    private OffsetIndex(Path file, long baseOffset, FileChannel channel) {
        this.file = file;
        this.baseOffset = baseOffset;
        this.channel = channel;
    }

    static OffsetIndex open(Path file, long baseOffset) throws IOException {
        FileChannel channel = FileChannel.open(
                file,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );
        OffsetIndex index = new OffsetIndex(file, baseOffset, channel);
        index.load();
        return index;
    }

    private void load() throws IOException {
        long bytes = channel.size();
        int entries = (int) (bytes / ENTRY_BYTES);
        ByteBuffer buffer = ByteBuffer.allocate(entries * ENTRY_BYTES);
        while (buffer.hasRemaining()) {
            if (channel.read(buffer, buffer.position()) < 0) {
                break;
            }
        }
        buffer.flip();
        size = 0;
        while (buffer.remaining() >= ENTRY_BYTES) {
            addInMemory(buffer.getInt(), buffer.getInt());
        }
        if (bytes % ENTRY_BYTES != 0) {
            // A partial trailing entry is the result of a torn write; drop it.
            channel.truncate((long) size * ENTRY_BYTES);
        }
    }

    /**
     * @return whether the loaded entries are strictly increasing and point inside the segment
     */
    boolean isConsistentWith(long segmentSize) {
        for (int i = 0; i < size; i++) {
            if (positions[i] < 0 || positions[i] >= segmentSize) {
                return false;
            }
            if (i > 0 && (relativeOffsets[i] <= relativeOffsets[i - 1]
                    || positions[i] <= positions[i - 1])) {
                return false;
            }
        }
        return true;
    }

    void append(long offset, long position) throws IOException {
        int relative = Math.toIntExact(offset - baseOffset);
        if (size > 0 && relative <= relativeOffsets[size - 1]) {
            return;
        }
        ByteBuffer entry = ByteBuffer.allocate(ENTRY_BYTES);
        entry.putInt(relative).putInt(Math.toIntExact(position)).flip();
        long writePosition = (long) size * ENTRY_BYTES;
        while (entry.hasRemaining()) {
            writePosition += channel.write(entry, writePosition);
        }
        addInMemory(relative, Math.toIntExact(position));
    }

    private void addInMemory(int relative, int position) {
        if (size == relativeOffsets.length) {
            relativeOffsets = Arrays.copyOf(relativeOffsets, size * 2);
            positions = Arrays.copyOf(positions, size * 2);
        }
        relativeOffsets[size] = relative;
        positions[size] = position;
        size++;
    }

    /**
     * @return byte position of the closest indexed record at or before {@code offset}
     */
    long lookup(long offset) {
        long relative = offset - baseOffset;
        int low = 0;
        int high = size - 1;
        int found = -1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            if (relativeOffsets[mid] <= relative) {
                found = mid;
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        return found < 0 ? 0 : positions[found];
    }

    void reset() throws IOException {
        size = 0;
        channel.truncate(0);
    }

    int entries() {
        return size;
    }

    void flush() throws IOException {
        channel.force(true);
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }

    void delete() throws IOException {
        close();
        Files.deleteIfExists(file);
    }
}
