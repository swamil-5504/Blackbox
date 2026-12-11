package org.blackbox.consumer;

import org.blackbox.events.EventLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class ConsumerGroupManagerTest {

    @TempDir
    Path dir;

    private final AtomicLong clock = new AtomicLong(1_000_000);
    private final Map<String, Integer> topics = Map.of("orders", 6, "payments", 2);

    private ConsumerGroupManager manager(Path stateFile) {
        return new ConsumerGroupManager(
                topic -> {
                    Integer count = topics.get(topic);
                    if (count == null) {
                        throw new IllegalArgumentException("Topic does not exist: " + topic);
                    }
                    return count;
                },
                10_000,
                clock::get,
                stateFile,
                new EventLog("test", 100)
        );
    }

    @Test
    void rebalancesOnJoinAndLeaveAndIncrementsGeneration() {
        ConsumerGroupManager manager = manager(null);
        manager.createGroup("g");
        manager.subscribeTopic("g", "orders");
        assertEquals(2, manager.registerConsumer("g", "c1"));
        assertEquals(List.of(0, 1, 2, 3, 4, 5), manager.assignedPartitions("g", "c1", "orders"));

        manager.registerConsumer("g", "c2");
        manager.registerConsumer("g", "c3");
        assertEquals(List.of(0, 3), manager.assignedPartitions("g", "c1", "orders"));
        assertEquals(List.of(1, 4), manager.assignedPartitions("g", "c2", "orders"));
        assertEquals(List.of(2, 5), manager.assignedPartitions("g", "c3", "orders"));

        manager.removeConsumer("g", "c2");
        assertEquals(List.of(0, 2, 4), manager.assignedPartitions("g", "c1", "orders"));
        assertEquals(List.of(1, 3, 5), manager.assignedPartitions("g", "c3", "orders"));
        assertEquals(5, manager.snapshot("g").generation());
        assertEquals(5, manager.snapshot("g").history().size());
    }

    @Test
    void expiresMembersThatStopHeartbeatingAndRebalances() {
        ConsumerGroupManager manager = manager(null);
        manager.createGroup("g");
        manager.subscribeTopic("g", "orders");
        manager.registerConsumer("g", "alive");
        manager.registerConsumer("g", "crashed");

        clock.addAndGet(6_000);
        manager.heartbeat("g", "alive");
        assertTrue(manager.expireInactiveMembers().isEmpty());

        clock.addAndGet(6_000); // crashed: 12 s silent; alive: 6 s
        assertEquals(List.of("g/crashed"), manager.expireInactiveMembers());
        assertEquals(List.of("alive"), manager.getGroup("g").getMembers());
        assertEquals(List.of(0, 1, 2, 3, 4, 5), manager.assignedPartitions("g", "alive", "orders"));
        assertThrows(ConsumerGroupManager.UnknownMemberException.class, () -> manager.heartbeat("g", "crashed"));
    }

    @Test
    void fetchingCountsAsLiveness() {
        ConsumerGroupManager manager = manager(null);
        manager.createGroup("g");
        manager.subscribeTopic("g", "orders");
        manager.registerConsumer("g", "c1");
        for (int i = 0; i < 5; i++) {
            clock.addAndGet(5_000);
            manager.validateOwnership("g", "c1", "orders", 0);
            assertTrue(manager.expireInactiveMembers().isEmpty());
        }
    }

    @Test
    void rejectsPartitionsOwnedByOtherMembers() {
        ConsumerGroupManager manager = manager(null);
        manager.createGroup("g");
        manager.subscribeTopic("g", "payments");
        manager.registerConsumer("g", "c1");
        manager.registerConsumer("g", "c2");
        assertThrows(IllegalArgumentException.class, () -> manager.validateOwnership("g", "c1", "payments", 1));
        assertThrows(IllegalArgumentException.class, () -> manager.validateOwnership("g", "c1", "orders", 0));
        assertThrows(IllegalArgumentException.class, () -> manager.subscribeTopic("g", "missing"));
    }

    @Test
    void groupDefinitionsSurviveRestartButMembersMustRejoin() {
        Path state = dir.resolve("groups/registry.json");
        ConsumerGroupManager first = manager(state);
        first.createGroup("g");
        first.subscribeTopic("g", "orders");
        first.registerConsumer("g", "c1");

        ConsumerGroupManager second = manager(state);
        assertEquals(java.util.Set.of("g"), second.listGroups());
        assertEquals(java.util.Set.of("orders"), second.subscriptions("g"));
        assertTrue(second.getGroup("g").getMembers().isEmpty());
        second.registerConsumer("g", "c1");
        assertEquals(6, second.assignedPartitions("g", "c1", "orders").size());
    }

    @Test
    void concurrentJoinsLeavesAndExpiryKeepAssignmentsConsistent() throws Exception {
        ConsumerGroupManager manager = manager(null);
        manager.createGroup("g");
        manager.subscribeTopic("g", "orders");
        ExecutorService pool = Executors.newFixedThreadPool(8);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
            int thread = t;
            futures.add(pool.submit(() -> {
                start.await();
                for (int i = 0; i < 200; i++) {
                    String id = "c" + thread + "-" + (i % 5);
                    manager.registerConsumer("g", id);
                    manager.heartbeat("g", id);
                    if (i % 3 == 0) {
                        manager.removeConsumer("g", id);
                    }
                    manager.expireInactiveMembers();
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> future : futures) {
            future.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();

        ConsumerGroupManager.GroupSnapshot snapshot = manager.snapshot("g");
        Map<String, List<Integer>> assignment = snapshot.assignments().get("orders");
        List<Integer> all = new ArrayList<>();
        assignment.values().forEach(all::addAll);
        all.sort(Integer::compare);
        if (!snapshot.members().isEmpty()) {
            assertEquals(List.of(0, 1, 2, 3, 4, 5), all, "every partition assigned exactly once");
        }
        assertEquals(snapshot.members().size(), assignment.size());
    }
}
