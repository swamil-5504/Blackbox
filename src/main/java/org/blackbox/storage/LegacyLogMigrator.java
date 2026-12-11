package org.blackbox.storage;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Converts a log written by the original single-file format
 * ({@code partition-N.log}: offset, timestamp, key length, key, value length,
 * value) into a segmented log directory. Records are copied until the first
 * incomplete or inconsistent record; the original file is kept with a
 * {@code .migrated} suffix.
 */
public final class LegacyLogMigrator {

    private static final Logger log = LoggerFactory.getLogger(LegacyLogMigrator.class);

    private LegacyLogMigrator() {
    }

    public record Result(int records, long skippedBytes) {
    }

    public static Result migrate(Path legacyFile, Path targetDirectory, LogConfig config) throws IOException {
        if (Files.exists(targetDirectory)) {
            throw new IOException("Migration target already exists: " + targetDirectory);
        }
        Path staging = targetDirectory.resolveSibling(targetDirectory.getFileName() + ".migrating");
        if (Files.exists(staging)) {
            deleteDirectory(staging);
        }

        int records = 0;
        long validBytes = 0;
        long fileSize;
        try (FileChannel channel = FileChannel.open(legacyFile, StandardOpenOption.READ);
             PartitionLog target = new PartitionLog(staging, config)) {
            fileSize = channel.size();
            long position = 0;
            while (position < fileSize) {
                ByteBuffer header = ByteBuffer.allocate(Long.BYTES * 2 + Integer.BYTES);
                if (!readFully(channel, header, position)) {
                    break;
                }
                header.flip();
                long offset = header.getLong();
                long timestamp = header.getLong();
                int keyLength = header.getInt();
                long cursor = position + header.capacity();
                if (offset != records || keyLength < 0 || keyLength > fileSize - cursor) {
                    break;
                }
                ByteBuffer key = ByteBuffer.allocate(keyLength);
                if (!readFully(channel, key, cursor)) {
                    break;
                }
                cursor += keyLength;
                ByteBuffer valueLengthBuffer = ByteBuffer.allocate(Integer.BYTES);
                if (!readFully(channel, valueLengthBuffer, cursor)) {
                    break;
                }
                valueLengthBuffer.flip();
                int valueLength = valueLengthBuffer.getInt();
                cursor += Integer.BYTES;
                if (valueLength < 0 || valueLength > fileSize - cursor) {
                    break;
                }
                ByteBuffer value = ByteBuffer.allocate(valueLength);
                if (!readFully(channel, value, cursor)) {
                    break;
                }
                cursor += valueLength;

                String keyText = keyLength == 0 ? null : new String(key.array(), StandardCharsets.UTF_8);
                target.appendAsLeader(
                        keyText,
                        new String(value.array(), StandardCharsets.UTF_8),
                        timestamp,
                        0,
                        null,
                        LogRecord.NO_SEQUENCE
                );
                records++;
                position = cursor;
                validBytes = cursor;
            }
        }

        Files.move(staging, targetDirectory);
        Files.move(legacyFile, legacyFile.resolveSibling(legacyFile.getFileName() + ".migrated"));
        long skipped = fileSize - validBytes;
        if (skipped > 0) {
            log.warn("Legacy log {} had {} invalid trailing byte(s); {} record(s) migrated",
                    legacyFile, skipped, records);
        } else {
            log.info("Migrated legacy log {} ({} record(s))", legacyFile, records);
        }
        return new Result(records, skipped);
    }

    private static boolean readFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, position + buffer.position());
            if (read <= 0) {
                return false;
            }
        }
        return true;
    }

    private static void deleteDirectory(Path directory) throws IOException {
        try (var files = Files.list(directory)) {
            for (Path file : files.toList()) {
                Files.deleteIfExists(file);
            }
        }
        Files.deleteIfExists(directory);
    }
}
