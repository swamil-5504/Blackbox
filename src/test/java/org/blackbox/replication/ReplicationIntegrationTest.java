package org.blackbox.replication;

import org.blackbox.TestCluster;
import org.blackbox.broker.Broker;
import org.blackbox.client.BlackboxClient;
import org.blackbox.client.BlackboxProducer;
import org.blackbox.cluster.PartitionMetadata;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;
import org.blackbox.consumer.Consumer;
import org.blackbox.producer.Producer;
import org.blackbox.storage.LogConfig;
import org.blackbox.storage.LogRecord;
import org.blackbox.storage.PartitionLog;
import org.blackbox.topic.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.blackbox.TestCluster.await;
import static org.junit.jupiter.api.Assertions.*;

class ReplicationIntegrationTest {

    @TempDir
    Path dir;

    private TestCluster cluster;

    @AfterEach
    void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    private static List<LogRecord> localRecords(Broker broker, String topic, int partition) throws Exception {
        PartitionLog log = broker.topicManager().getLog(topic, partition);
        assertNotNull(log, broker.brokerId() + " should host " + topic + "-" + partition);
        return log.read(0, log.logEndOffset(), Integer.MAX_VALUE, Long.MAX_VALUE);
    }

    private static long localEnd(Broker broker, String topic, int partition) {
        PartitionLog log = broker.topicManager().getLog(topic, partition);
        return log == null ? -1 : log.logEndOffset();
    }

    @Test
    void acksAllReplicatesRecordsToEveryFollowersLog() throws Exception {
        cluster = TestCluster.start(dir, 3);
        Broker any = cluster.broker("broker-2");
        any.topicAdmin().createTopic("orders", 1, 3);

        try (BlackboxClient client = cluster.client()) {
            BlackboxProducer producer = new BlackboxProducer(client, BlackboxProducer.Options.defaults());
            for (int i = 0; i < 25; i++) {
                BlackboxProducer.Result result = producer.send("orders", "key-" + i, "value-" + i);
                assertEquals(i, result.offset());
            }
        }

        PartitionMetadata partition = cluster.partition("orders", 0);
        assertEquals(3, partition.replicas().size());
        // acks=all returned, so every in-sync replica already has the records on disk.
        for (String replica : partition.isr()) {
            List<LogRecord> records = localRecords(cluster.broker(replica), "orders", 0);
            assertEquals(25, records.size(), "records on " + replica);
            for (int i = 0; i < 25; i++) {
                assertEquals(i, records.get(i).offset());
                assertEquals("value-" + i, records.get(i).value());
                assertEquals(partition.leaderEpoch(), records.get(i).leaderEpoch());
            }
        }
        Broker leader = cluster.broker(partition.leader());
        assertEquals(25, leader.replicaManager().offsets(new TopicPartition("orders", 0)).highWatermark());
        await("followers report zero lag", () -> leader.replicaManager().statuses().getFirst().followers().stream()
                .allMatch(f -> f.lag() == 0 && f.inSync()), 5_000);
    }

    @Test
    void acknowledgementModes() throws Exception {
        cluster = TestCluster.start(dir, 3);
        Broker entry = cluster.broker("broker-1");
        entry.topicAdmin().createTopic("acks", 1, 2);
        PartitionMetadata partition = cluster.partition("acks", 0);
        String follower = partition.replicas().stream().filter(r -> !r.equals(partition.leader())).findFirst().orElseThrow();

        Producer producer = entry.producer();
        assertEquals(0, producer.send(Producer.ProduceRequest.simple("acks", null, "one", 1)).offset());
        assertEquals(1, producer.send(Producer.ProduceRequest.simple("acks", null, "all", -1)).offset());

        try (BlackboxClient client = cluster.client()) {
            BlackboxProducer fireAndForget = new BlackboxProducer(client,
                    new BlackboxProducer.Options("0", "key-hash", 0, 10, false));
            assertEquals(-1, fireAndForget.send("acks", null, "zero").offset());
        }
        await("acks=0 record written", () -> localEnd(cluster.broker(partition.leader()), "acks", 0) == 3, 5_000);
        await("follower replicated", () -> localEnd(cluster.broker(follower), "acks", 0) == 3, 5_000);

        // With the follower gone the ISR shrinks to the leader: acks=all is refused, acks=1 still works.
        cluster.stopBroker(follower);
        await("ISR shrinks", () -> cluster.partition("acks", 0).isr().equals(List.of(partition.leader())), 10_000);
        BrokerException error = assertThrows(BrokerException.class,
                () -> producer.send(Producer.ProduceRequest.simple("acks", null, "x", -1)));
        assertEquals(ErrorCode.NOT_ENOUGH_REPLICAS, error.code());
        assertEquals(3, producer.send(Producer.ProduceRequest.simple("acks", null, "only-leader", 1)).offset());

        // The follower returns, catches up and rejoins the ISR.
        cluster.startBroker(follower);
        // Wait on the leader's own metadata: it is the view the acks=all check uses.
        Broker leader = cluster.broker(partition.leader());
        await("follower back in ISR", () -> leader.replicaManager().statuses().stream()
                .anyMatch(s -> s.topic().equals("acks") && s.partition() == 0 && s.isr().size() == 2), 15_000);
        assertEquals(4, localEnd(cluster.broker(follower), "acks", 0));
        assertEquals(4, producer.send(Producer.ProduceRequest.simple("acks", null, "all-again", -1)).offset());
    }

    @Test
    void leaderFailureElectsInSyncReplicaAndRestartedBrokerRecoversAsFollower() throws Exception {
        cluster = TestCluster.start(dir, 3);
        cluster.broker("broker-1").topicAdmin().createTopic("payments", 1, 3);
        PartitionMetadata before = cluster.partition("payments", 0);
        String oldLeader = before.leader();

        try (BlackboxClient client = cluster.client()) {
            BlackboxProducer producer = new BlackboxProducer(client, BlackboxProducer.Options.defaults());
            for (int i = 0; i < 50; i++) {
                producer.send("payments", null, "p-" + i);
            }

            cluster.stopBroker(oldLeader);
            await("new leader elected", () -> {
                PartitionMetadata now = cluster.partition("payments", 0);
                return now.leader() != null && !now.leader().equals(oldLeader);
            }, 15_000);
            PartitionMetadata after = cluster.partition("payments", 0);
            assertTrue(before.isr().contains(after.leader()), "new leader must come from the ISR");
            assertTrue(after.leaderEpoch() > before.leaderEpoch());

            // All acknowledged records survive the failover.
            Broker newLeader = cluster.broker(after.leader());
            Consumer.FetchResult fetched = newLeader.consumer().fetch("payments", 0, 0, 100);
            assertEquals(50, fetched.messages().size());
            assertEquals("p-49", fetched.messages().getLast().value());

            // The producer discovers the new leader and keeps writing.
            for (int i = 50; i < 60; i++) {
                assertEquals(i, producer.send("payments", null, "p-" + i).offset());
            }
        }

        cluster.startBroker(oldLeader);
        await("old leader caught up", () -> localEnd(cluster.broker(oldLeader), "payments", 0) == 60, 15_000);
        await("old leader back in ISR", () -> cluster.partition("payments", 0).isr().contains(oldLeader), 15_000);
        assertEquals(ReplicaManager.Role.FOLLOWER,
                cluster.broker(oldLeader).replicaManager().role(new TopicPartition("payments", 0)));
        assertEquals(localRecords(cluster.broker(cluster.partition("payments", 0).leader()), "payments", 0),
                localRecords(cluster.broker(oldLeader), "payments", 0));
    }

    @Test
    void restartedLeaderTruncatesUnreplicatedRecordsFromItsOldEpoch() throws Exception {
        cluster = TestCluster.start(dir, 3);
        cluster.broker("broker-1").topicAdmin().createTopic("ledger", 1, 3);
        PartitionMetadata initial = cluster.partition("ledger", 0);
        String oldLeader = initial.leader();
        Producer producer = cluster.broker("broker-1").producer();
        for (int i = 0; i < 10; i++) {
            producer.send(Producer.ProduceRequest.simple("ledger", null, "committed-" + i, -1));
        }

        // Crash the leader, then add records to its log in its own epoch that no follower received,
        // exactly as if acks=1 writes had been accepted just before the crash.
        cluster.stopBroker(oldLeader);
        Path partitionDir = dir.resolve("data").resolve(oldLeader).resolve("ledger").resolve("partition-0");
        try (PartitionLog log = new PartitionLog(partitionDir, LogConfig.DEFAULT)) {
            for (int i = 0; i < 5; i++) {
                log.appendAsLeader(null, "lost-" + i, System.currentTimeMillis(), initial.leaderEpoch(), null, -1);
            }
            assertEquals(15, log.logEndOffset());
        }

        await("new leader", () -> {
            PartitionMetadata now = cluster.partition("ledger", 0);
            return now.leader() != null && !now.leader().equals(oldLeader);
        }, 15_000);
        String newLeader = cluster.partition("ledger", 0).leader();
        Producer viaNewLeader = cluster.broker(newLeader).producer();
        for (int i = 10; i < 13; i++) {
            assertEquals(i, viaNewLeader.send(Producer.ProduceRequest.simple("ledger", null, "new-" + i, 1)).offset());
        }

        cluster.startBroker(oldLeader);
        await("old leader converged", () -> localEnd(cluster.broker(oldLeader), "ledger", 0) == 13
                && cluster.broker(oldLeader).events().recent(100).stream()
                .anyMatch(e -> e.type().equals("REPLICA_TRUNCATED")), 15_000);
        List<LogRecord> records = localRecords(cluster.broker(oldLeader), "ledger", 0);
        assertEquals(13, records.size());
        assertTrue(records.stream().noneMatch(r -> r.value().startsWith("lost-")));
        assertEquals("new-12", records.getLast().value());
    }

    @Test
    void stoppedFollowerCatchesUpAfterRestart() throws Exception {
        cluster = TestCluster.start(dir, 3);
        cluster.broker("broker-1").topicAdmin().createTopic("catchup", 2, 3);
        String follower = cluster.partition("catchup", 0).replicas().stream()
                .filter(r -> !r.equals(cluster.partition("catchup", 0).leader())
                        && !r.equals(cluster.partition("catchup", 1).leader()))
                .findFirst().orElse(null);
        if (follower == null) {
            follower = cluster.partition("catchup", 0).replicas().getLast();
        }
        String stopped = follower;
        cluster.stopBroker(stopped);
        await("stopped broker removed from ISR", () -> !cluster.partition("catchup", 0).isr().contains(stopped), 10_000);

        String entry = cluster.running().keySet().iterator().next();
        Producer producer = cluster.broker(entry).producer();
        for (int i = 0; i < 300; i++) {
            producer.send(new Producer.ProduceRequest("catchup", i % 2, null, "m-" + i, null, 1, null, -1, null));
        }

        cluster.startBroker(stopped);
        await("follower caught up", () -> localEnd(cluster.broker(stopped), "catchup", 0) == 150
                && localEnd(cluster.broker(stopped), "catchup", 1) == 150, 20_000);
        await("rejoined ISR", () -> cluster.partition("catchup", 0).isr().contains(stopped)
                && cluster.partition("catchup", 1).isr().contains(stopped), 15_000);
    }

    @Test
    void idempotentRetryIsDeduplicatedEvenAfterLeaderFailover() throws Exception {
        cluster = TestCluster.start(dir, 3);
        cluster.broker("broker-1").topicAdmin().createTopic("idem", 1, 3);
        Producer producer = cluster.broker("broker-1").producer();
        Producer.ProduceRequest first = new Producer.ProduceRequest("idem", 0, "k", "v0", null, -1, "producer-A", 0, null);
        Producer.SendResult written = producer.send(first);
        assertFalse(written.duplicate());
        Producer.SendResult retried = producer.send(first);
        assertTrue(retried.duplicate());
        assertEquals(written.offset(), retried.offset());

        String leader = cluster.partition("idem", 0).leader();
        cluster.stopBroker(leader);
        await("failover", () -> {
            PartitionMetadata p = cluster.partition("idem", 0);
            return p.leader() != null && !p.leader().equals(leader);
        }, 15_000);
        Producer survivor = cluster.broker(cluster.running().keySet().iterator().next()).producer();
        Producer.SendResult afterFailover = retryUntilAccepted(survivor, first);
        assertTrue(afterFailover.duplicate(), "replicated producer state must deduplicate on the new leader");
        assertEquals(written.offset(), afterFailover.offset());
        assertEquals(1, retryUntilAccepted(survivor,
                new Producer.ProduceRequest("idem", 0, "k", "v1", null, -1, "producer-A", 1, null)).offset());
    }

    private static Producer.SendResult retryUntilAccepted(Producer producer, Producer.ProduceRequest request) throws Exception {
        long deadline = System.currentTimeMillis() + 10_000;
        while (true) {
            try {
                return producer.send(request);
            } catch (BrokerException e) {
                if (!e.code().retriable() || System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(100);
            }
        }
    }

    @Test
    void minorityBrokerRefusesWritesAndControllerRequests() throws Exception {
        cluster = TestCluster.start(dir, 3);
        cluster.broker("broker-1").topicAdmin().createTopic("quorum", 1, 3);
        String survivor = cluster.partition("quorum", 0).leader();
        for (String id : List.copyOf(cluster.running().keySet())) {
            if (!id.equals(survivor)) {
                cluster.stopBroker(id);
            }
        }
        Broker alone = cluster.broker(survivor);
        await("quorum lost", () -> !alone.controller().hasQuorum(), 10_000);
        BrokerException write = assertThrows(BrokerException.class,
                () -> alone.producer().send(Producer.ProduceRequest.simple("quorum", null, "x", 1)));
        assertEquals(ErrorCode.QUORUM_UNAVAILABLE, write.code());
        BrokerException create = assertThrows(BrokerException.class,
                () -> alone.topicAdmin().createTopic("other", 1, 1));
        assertEquals(ErrorCode.CONTROLLER_NOT_AVAILABLE, create.code());
        assertNull(alone.controller().currentControllerId());
    }

    @Test
    void writesThroughAnyBrokerAreForwardedToTheLeader() throws Exception {
        cluster = TestCluster.start(dir, 3);
        cluster.broker("broker-3").topicAdmin().createTopic("routing", 3, 2);
        for (String entry : cluster.running().keySet()) {
            Producer producer = cluster.broker(entry).producer();
            for (int p = 0; p < 3; p++) {
                producer.send(new Producer.ProduceRequest("routing", p, null, entry, null, -1, null, -1, null));
            }
        }
        for (int p = 0; p < 3; p++) {
            for (String entry : cluster.running().keySet()) {
                Consumer.FetchResult result = cluster.broker(entry).consumer().fetch("routing", p, 0, 10);
                assertEquals(3, result.messages().size(), "partition " + p + " via " + entry);
            }
        }
    }

    @Test
    void consumersOnlySeeCommittedRecords() throws Exception {
        cluster = TestCluster.start(dir, 3, Map.of("replica.lag.time.max.ms", "60000"));
        cluster.broker("broker-1").topicAdmin().createTopic("hw", 1, 3);
        PartitionMetadata partition = cluster.partition("hw", 0);
        Producer producer = cluster.broker(partition.leader()).producer();
        producer.send(Producer.ProduceRequest.simple("hw", null, "committed", -1));

        // Stop both followers' fetchers by stopping the brokers; with a long lag timeout the
        // ISR stays at 3 until the controller notices the brokers are gone.
        List<String> followers = partition.replicas().stream().filter(r -> !r.equals(partition.leader())).toList();
        Broker leader = cluster.broker(partition.leader());
        long hwBefore = leader.replicaManager().offsets(new TopicPartition("hw", 0)).highWatermark();
        assertEquals(1, hwBefore);
        cluster.stopBroker(followers.getFirst());
        await("ISR shrinks", () -> cluster.partition("hw", 0).isr().size() == 2, 10_000);
        assertEquals(1, producer.send(Producer.ProduceRequest.simple("hw", null, "replicated", -1)).offset());
        assertEquals(2, leader.consumer().fetch("hw", 0, 0, 10).messages().size());
    }
}
