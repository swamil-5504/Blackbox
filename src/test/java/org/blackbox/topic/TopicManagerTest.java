package org.blackbox.topic;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class TopicManagerTest {

    @TempDir
    Path dir;

    @Test
    void recoversTopicsAndMigratesLegacyLayoutOnStartup() throws IOException {
        Path legacyTopic = dir.resolve("orders");
        Files.createDirectories(legacyTopic);
        byte[] key = "order-404".getBytes(StandardCharsets.UTF_8);
        byte[] value = "Order created".getBytes(StandardCharsets.UTF_8);
        ByteBuffer record = ByteBuffer.allocate(24 + key.length + value.length);
        record.putLong(0).putLong(1L).putInt(key.length).put(key).putInt(value.length).put(value);
        Files.write(legacyTopic.resolve("partition-0.log"), record.array());
        Files.write(legacyTopic.resolve("partition-1.log"), new byte[0]);
        Files.createDirectories(dir.resolve("__cluster"));

        try (TopicManager manager = new TopicManager(dir)) {
            assertEquals(java.util.Set.of("orders"), manager.listTopics());
            assertEquals(2, manager.getPartitionCount("orders"));
            assertEquals(1, manager.getPartitionLog("orders", 0).logEndOffset());
            assertNull(manager.topicId("orders"));
        }
        try (TopicManager manager = new TopicManager(dir)) {
            assertEquals(1, manager.getPartitionLog("orders", 0).logEndOffset());
        }
    }

    @Test
    void replacesStaleDataWhenTopicIdChanges() throws IOException {
        try (TopicManager manager = new TopicManager(dir)) {
            var log = manager.getOrCreateLog("events", 0, "id-1");
            log.appendAsLeader(null, "old", 1, 0, null, -1);
            assertEquals("id-1", manager.topicId("events"));
        }
        try (TopicManager manager = new TopicManager(dir)) {
            assertEquals("id-1", manager.topicId("events"));
            var log = manager.getOrCreateLog("events", 0, "id-2");
            assertEquals(0, log.logEndOffset());
            assertEquals("id-2", manager.topicId("events"));
        }
    }

    @Test
    void rejectsReservedAndInvalidNames() {
        assertThrows(IllegalArgumentException.class, () -> TopicManager.validateTopicName("__internal"));
        assertThrows(IllegalArgumentException.class, () -> TopicManager.validateTopicName("bad/name"));
        assertThrows(IllegalArgumentException.class, () -> TopicManager.validateTopicName(".."));
        assertDoesNotThrow(() -> TopicManager.validateTopicName("orders.v2_test-1"));
    }

    @Test
    void deleteTopicRemovesLocalData() throws IOException {
        try (TopicManager manager = new TopicManager(dir)) {
            manager.createTopic("tmp", 2);
            manager.deleteTopic("tmp");
            assertFalse(Files.exists(dir.resolve("tmp")));
            assertTrue(manager.listTopics().isEmpty());
        }
    }
}
