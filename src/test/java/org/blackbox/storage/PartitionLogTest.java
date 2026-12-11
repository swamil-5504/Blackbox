package org.blackbox.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class PartitionLogTest {

    @TempDir
    Path dir;

    private static final LogConfig SMALL_SEGMENTS = new LogConfig(1024, 256, 64 * 1024, -1, -1, false);

    private static long append(PartitionLog log, String key, String value) throws IOException {
        return log.appendAsLeader(key, value, System.currentTimeMillis(), 0, null, LogRecord.NO_SEQUENCE).offset();
    }

    private static List<LogRecord> readAll(PartitionLog log) throws IOException {
        return log.read(0, log.logEndOffset(), Integer.MAX_VALUE, Long.MAX_VALUE);
    }

    private long segmentFiles(Path partitionDir) throws IOException {
        try (Stream<Path> files = Files.list(partitionDir)) {
            return files.filter(p -> p.toString().endsWith(".log")).count();
        }
    }

    @Test
    void appendsSequentialOffsetsAndRoundTripsNullKeys() throws IOException {
        try (PartitionLog log = new PartitionLog(dir.resolve("p0"), LogConfig.DEFAULT)) {
            assertEquals(0, append(log, null, "a"));
            assertEquals(1, append(log, "", "b"));
            assertEquals(2, append(log, "k", "c"));
            List<LogRecord> records = readAll(log);
            assertEquals(3, records.size());
            assertNull(records.get(0).key());
            assertEquals("", records.get(1).key());
            assertEquals("k", records.get(2).key());
            assertEquals(3, log.logEndOffset());
        }
    }

    @Test
    void rollsSegmentsAndReadsAcrossThem() throws IOException {
        Path partitionDir = dir.resolve("p0");
        try (PartitionLog log = new PartitionLog(partitionDir, SMALL_SEGMENTS)) {
            for (int i = 0; i < 200; i++) {
                append(log, "key-" + i, "value-" + i + "-" + "x".repeat(20));
            }
            assertTrue(log.segmentCount() > 5, "expected several segments, got " + log.segmentCount());
            assertEquals(log.segmentCount(), segmentFiles(partitionDir));

            List<LogRecord> slice = log.read(97, log.logEndOffset(), 10, Long.MAX_VALUE);
            assertEquals(10, slice.size());
            for (int i = 0; i < 10; i++) {
                assertEquals(97 + i, slice.get(i).offset());
                assertEquals("key-" + (97 + i), slice.get(i).key());
            }
            assertEquals(200, readAll(log).size());
        }
    }

    @Test
    void offsetIndexIsPersistedAndReusedAfterCleanShutdown() throws IOException {
        Path partitionDir = dir.resolve("p0");
        try (PartitionLog log = new PartitionLog(partitionDir, SMALL_SEGMENTS)) {
            for (int i = 0; i < 100; i++) {
                append(log, null, "value-" + i + "-" + "y".repeat(40));
            }
        }
        try (Stream<Path> files = Files.list(partitionDir)) {
            assertTrue(files.filter(p -> p.toString().endsWith(".index"))
                    .allMatch(p -> p.toFile().length() > 0 && p.toFile().length() % 8 == 0));
        }
        try (PartitionLog log = new PartitionLog(partitionDir, SMALL_SEGMENTS)) {
            assertTrue(log.recoveryReport().cleanShutdown());
            assertEquals(100, log.logEndOffset());
            assertEquals("value-63-" + "y".repeat(40), log.read(63, 100, 1, Long.MAX_VALUE).getFirst().value());
            assertEquals(100, append(log, null, "next"));
        }
    }

    @Test
    void recoversFromTornWriteWithoutLosingEarlierRecords() throws IOException {
        Path partitionDir = dir.resolve("p0");
        try (PartitionLog log = new PartitionLog(partitionDir, LogConfig.DEFAULT)) {
            for (int i = 0; i < 10; i++) {
                append(log, null, "message-" + i);
            }
        }
        simulateCrash(partitionDir);
        Path segment = partitionDir.resolve(LogSegment.fileName(0, ".log"));
        long fullSize = Files.size(segment);
        try (FileChannel channel = FileChannel.open(segment, StandardOpenOption.WRITE)) {
            channel.truncate(fullSize - 5); // tear the last record
        }

        try (PartitionLog log = new PartitionLog(partitionDir, LogConfig.DEFAULT)) {
            assertFalse(log.recoveryReport().cleanShutdown());
            assertTrue(log.recoveryReport().truncatedBytes() > 0);
            assertEquals(9, log.logEndOffset());
            List<LogRecord> records = readAll(log);
            assertEquals(9, records.size());
            assertEquals("message-8", records.getLast().value());
            assertEquals(9, append(log, null, "after-recovery"));
        }
    }

    @Test
    void recoveryTruncatesAtCorruptedRecordAndGarbageTail() throws IOException {
        Path partitionDir = dir.resolve("p0");
        try (PartitionLog log = new PartitionLog(partitionDir, LogConfig.DEFAULT)) {
            for (int i = 0; i < 5; i++) {
                append(log, null, "message-" + i);
            }
        }
        simulateCrash(partitionDir);
        Path segment = partitionDir.resolve(LogSegment.fileName(0, ".log"));
        long size = Files.size(segment);
        try (FileChannel channel = FileChannel.open(segment, StandardOpenOption.WRITE, StandardOpenOption.READ)) {
            // flip one byte inside the value of the last record
            ByteBuffer one = ByteBuffer.allocate(1);
            channel.read(one, size - 2);
            one.flip();
            byte flipped = (byte) (one.get() ^ 0x7F);
            channel.write(ByteBuffer.wrap(new byte[]{flipped}), size - 2);
            // and append random garbage
            channel.write(ByteBuffer.wrap("garbage!".getBytes(StandardCharsets.UTF_8)), size);
        }
        try (PartitionLog log = new PartitionLog(partitionDir, LogConfig.DEFAULT)) {
            assertEquals(4, log.logEndOffset());
            assertEquals("message-3", readAll(log).getLast().value());
        }
    }

    @Test
    void retentionBySizeDeletesOldestClosedSegmentsOnlyBelowLimitOffset() throws IOException {
        LogConfig config = new LogConfig(1024, 256, 64 * 1024, -1, 3000, false);
        try (PartitionLog log = new PartitionLog(dir.resolve("p0"), config)) {
            for (int i = 0; i < 300; i++) {
                append(log, null, "value-" + i + "-" + "z".repeat(30));
            }
            int before = log.segmentCount();
            // Nothing may be deleted when the limit offset is 0.
            assertEquals(0, log.deleteExpiredSegments(System.currentTimeMillis(), 0));
            int deleted = log.deleteExpiredSegments(System.currentTimeMillis(), log.logEndOffset());
            assertTrue(deleted > 0);
            assertEquals(before - deleted, log.segmentCount());
            assertTrue(log.sizeInBytes() <= 3000 + 1024 + 128);
            assertTrue(log.logStartOffset() > 0);
            List<LogRecord> fromZero = log.read(0, log.logEndOffset(), 1, Long.MAX_VALUE);
            assertEquals(log.logStartOffset(), fromZero.getFirst().offset());
        }
    }

    @Test
    void retentionByTimeDeletesExpiredSegments() throws IOException {
        LogConfig config = new LogConfig(1024, 256, 64 * 1024, 1000, -1, false);
        try (PartitionLog log = new PartitionLog(dir.resolve("p0"), config)) {
            long old = System.currentTimeMillis() - 60_000;
            for (int i = 0; i < 100; i++) {
                log.appendAsLeader(null, "old-" + i + "x".repeat(30), old, 0, null, LogRecord.NO_SEQUENCE);
            }
            for (int i = 0; i < 5; i++) {
                append(log, null, "new-" + i);
            }
            assertTrue(log.deleteExpiredSegments(System.currentTimeMillis(), log.logEndOffset()) > 0);
            assertEquals(1, log.segmentCount());
            assertEquals("new-4", readAll(log).getLast().value());
        }
    }

    @Test
    void truncationAndLeaderEpochEndOffsets() throws IOException {
        try (PartitionLog log = new PartitionLog(dir.resolve("p0"), SMALL_SEGMENTS)) {
            for (int i = 0; i < 50; i++) {
                log.appendAsLeader(null, "e0-" + i + "x".repeat(30), 1L, 0, null, -1);
            }
            for (int i = 0; i < 50; i++) {
                log.appendAsLeader(null, "e2-" + i + "x".repeat(30), 1L, 2, null, -1);
            }
            assertEquals(new PartitionLog.EpochEndOffset(0, 50), log.endOffsetForEpoch(0));
            assertEquals(new PartitionLog.EpochEndOffset(0, 50), log.endOffsetForEpoch(1));
            assertEquals(new PartitionLog.EpochEndOffset(2, 100), log.endOffsetForEpoch(2));
            assertEquals(new PartitionLog.EpochEndOffset(2, 100), log.endOffsetForEpoch(7));

            log.truncateTo(42);
            assertEquals(42, log.logEndOffset());
            assertEquals(0, log.latestEpoch());
            assertEquals("e0-41" + "x".repeat(30), readAll(log).getLast().value());
            assertThrows(IllegalStateException.class,
                    () -> log.appendAsLeader(null, "stale", 1L, -1, null, -1));
            assertEquals(42, log.appendAsLeader(null, "e3", 1L, 3, null, -1).offset());
        }
    }

    @Test
    void idempotentProducerRetriesAreNotWrittenTwice() throws IOException {
        Path partitionDir = dir.resolve("p0");
        try (PartitionLog log = new PartitionLog(partitionDir, LogConfig.DEFAULT)) {
            assertEquals(new PartitionLog.AppendResult(0, false), log.appendAsLeader(null, "a", 1, 0, "p1", 0));
            assertEquals(new PartitionLog.AppendResult(1, false), log.appendAsLeader(null, "b", 1, 0, "p1", 1));
            assertEquals(new PartitionLog.AppendResult(1, true), log.appendAsLeader(null, "b", 1, 0, "p1", 1));
            assertThrows(ProducerSequenceException.class, () -> log.appendAsLeader(null, "d", 1, 0, "p1", 5));
            assertEquals(2, log.logEndOffset());
        }
        simulateCrash(partitionDir);
        // Producer state is rebuilt from the records after an unclean restart.
        try (PartitionLog log = new PartitionLog(partitionDir, LogConfig.DEFAULT)) {
            assertTrue(log.appendAsLeader(null, "b", 1, 0, "p1", 1).duplicate());
            assertEquals(2, log.appendAsLeader(null, "c", 1, 0, "p1", 2).offset());
        }
    }

    @Test
    void followerAppendSkipsAlreadyReplicatedRecordsAndRejectsGaps() throws IOException {
        try (PartitionLog log = new PartitionLog(dir.resolve("p0"), LogConfig.DEFAULT)) {
            List<LogRecord> batch = List.of(
                    new LogRecord(0, 1, 0, null, -1, null, "a"),
                    new LogRecord(1, 1, 0, null, -1, null, "b")
            );
            assertEquals(2, log.appendAsFollower(batch));
            assertEquals(0, log.appendAsFollower(batch));
            assertEquals(2, log.logEndOffset());
            assertThrows(IllegalStateException.class,
                    () -> log.appendAsFollower(List.of(new LogRecord(5, 1, 0, null, -1, null, "x"))));
        }
    }

    @Test
    void migratesLegacySingleFileLogs() throws IOException {
        Path topicDir = dir.resolve("orders");
        Files.createDirectories(topicDir);
        Path legacy = topicDir.resolve("partition-0.log");
        ByteBuffer buffer = ByteBuffer.allocate(1024);
        String[][] records = {{"order-404", "Order created"}, {"", "Payment received"}};
        for (int i = 0; i < records.length; i++) {
            byte[] key = records[i][0].getBytes(StandardCharsets.UTF_8);
            byte[] value = records[i][1].getBytes(StandardCharsets.UTF_8);
            buffer.putLong(i).putLong(1000L + i).putInt(key.length).put(key).putInt(value.length).put(value);
        }
        buffer.putLong(2).putInt(7); // torn third record
        buffer.flip();
        try (FileChannel channel = FileChannel.open(legacy, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
            channel.write(buffer);
        }

        LegacyLogMigrator.Result result = LegacyLogMigrator.migrate(
                legacy, topicDir.resolve("partition-0"), LogConfig.DEFAULT);
        assertEquals(2, result.records());
        assertTrue(result.skippedBytes() > 0);
        assertTrue(Files.exists(topicDir.resolve("partition-0.log.migrated")));

        try (PartitionLog log = new PartitionLog(topicDir.resolve("partition-0"), LogConfig.DEFAULT)) {
            List<LogRecord> migrated = readAll(log);
            assertEquals(2, migrated.size());
            assertEquals("order-404", migrated.get(0).key());
            assertEquals(1000L, migrated.get(0).timestamp());
            assertNull(migrated.get(1).key());
            assertEquals("Payment received", migrated.get(1).value());
        }
    }

    /** Removes the clean-shutdown marker so the next open performs full recovery. */
    private static void simulateCrash(Path partitionDir) throws IOException {
        Files.deleteIfExists(partitionDir.resolve("log-state.json"));
    }
}
