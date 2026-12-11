package org.blackbox.broker;

import org.blackbox.cluster.BrokerMetadata;
import org.blackbox.cluster.BrokerRegistry;
import org.blackbox.cluster.ClusterConfig;
import org.blackbox.cluster.ClusterController;
import org.blackbox.cluster.HeartbeatMonitor;
import org.blackbox.cluster.InterBrokerClient;
import org.blackbox.cluster.InterBrokerServer;
import org.blackbox.cluster.MetadataManager;
import org.blackbox.common.BrokerException;
import org.blackbox.consumer.Consumer;
import org.blackbox.consumer.ConsumerGroupManager;
import org.blackbox.consumer.OffsetManager;
import org.blackbox.events.EventLog;
import org.blackbox.http.ManagementHttpServer;
import org.blackbox.metrics.BrokerStats;
import org.blackbox.network.BlackboxServer;
import org.blackbox.producer.Producer;
import org.blackbox.replication.ReplicaFetcherManager;
import org.blackbox.replication.ReplicaManager;
import org.blackbox.topic.TopicManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * One BLACKBOX broker process: storage, cluster membership, controller,
 * replication, client TCP server and (optionally) the management HTTP API.
 */
public final class Broker implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Broker.class);

    private final BrokerConfig config;
    private final long startedAt = System.currentTimeMillis();
    private final List<AutoCloseable> closeables = new ArrayList<>();

    private EventLog events;
    private BrokerStats stats;
    private TopicManager topicManager;
    private MetadataManager metadataManager;
    private BrokerRegistry registry;
    private BrokerMetadata localMetadata;
    private InterBrokerClient interBrokerClient;
    private ClusterController controller;
    private ReplicaManager replicaManager;
    private ReplicaFetcherManager fetchers;
    private OffsetManager offsetManager;
    private ConsumerGroupManager groupManager;
    private Producer producer;
    private Consumer consumer;
    private TopicAdmin topicAdmin;
    private HeartbeatMonitor heartbeatMonitor;
    private ScheduledExecutorService housekeeping;
    private ManagementHttpServer httpServer;
    private volatile boolean started;

    public Broker(BrokerConfig config) {
        this.config = config;
    }

    public synchronized Broker start() throws IOException {
        if (started) {
            return this;
        }
        String id = config.brokerId();
        ClusterConfig cluster = config.cluster();
        ClusterConfig.BrokerAddress address = config.address();
        log.info("Starting BLACKBOX broker {} (client {}, internal {}, http {}) in cluster {}",
                id, address.port(), address.internalPort(), address.httpPort(), cluster.getClusterName());

        events = new EventLog(id, 2_000);
        stats = new BrokerStats();
        topicManager = new TopicManager(config.dataDirectory(), config.log());
        closeables.add(topicManager);
        metadataManager = new MetadataManager(
                config.dataDirectory().resolve(TopicManager.RESERVED_PREFIX + "cluster").resolve("metadata.json"), events);

        localMetadata = new BrokerMetadata(id, cluster.getClusterName(), address.host(),
                address.port(), address.internalPort(), address.httpPort());
        registry = new BrokerRegistry();
        registry.register(localMetadata);

        interBrokerClient = new InterBrokerClient(id, cluster.getClusterName(),
                (int) Math.min(3_000, Math.max(500, config.heartbeatIntervalMs())));
        closeables.add(interBrokerClient);

        controller = new ClusterController(id, cluster, registry, metadataManager, interBrokerClient, events,
                config.uncleanLeaderElection(), config.controllerIntervalMs());
        replicaManager = new ReplicaManager(config, topicManager, metadataManager, controller, events, stats);
        fetchers = new ReplicaFetcherManager(id, cluster.getBrokers().keySet(), replicaManager, interBrokerClient,
                config.replicaFetchMaxWaitMs(), config.replicaFetchMaxBytes());

        offsetManager = new OffsetManager(config.offsetDirectory());
        groupManager = new ConsumerGroupManager(metadataManager::partitionCount, config.consumerSessionTimeoutMs(),
                System::currentTimeMillis, config.offsetDirectory().resolve("groups").resolve("registry.json"), events);
        producer = new Producer(id, metadataManager, replicaManager, interBrokerClient, config, stats);
        consumer = new Consumer(id, metadataManager, replicaManager, interBrokerClient, offsetManager, stats);
        topicAdmin = new TopicAdmin(config, metadataManager, controller, interBrokerClient);

        metadataManager.addListener(metadata -> {
            for (String group : groupManager.listGroups()) {
                for (String topic : groupManager.subscriptions(group)) {
                    if (metadata.topic(topic) == null) {
                        groupManager.onTopicDeleted(topic);
                    }
                }
            }
        });

        InterBrokerServer interBrokerServer = new InterBrokerServer(localMetadata, new BrokerRequestHandler(
                localMetadata, registry, metadataManager, controller, replicaManager, producer, consumer,
                this::statusReport));
        interBrokerServer.start();
        closeables.add(interBrokerServer);

        replicaManager.start();
        closeables.add(replicaManager);

        heartbeatMonitor = new HeartbeatMonitor(id, interBrokerClient, registry, cluster, metadataManager, events,
                config.heartbeatIntervalMs(), config.brokerSessionTimeoutMs());
        heartbeatMonitor.start();
        closeables.add(heartbeatMonitor);

        controller.start();
        closeables.add(controller);
        fetchers.start();
        closeables.add(fetchers);

        BlackboxServer clientServer = new BlackboxServer(address.port(), config, producer, consumer, groupManager,
                metadataManager, registry, controller, topicAdmin);
        clientServer.start();
        closeables.add(clientServer);

        if (address.httpPort() > 0) {
            httpServer = new ManagementHttpServer(this, address.httpPort());
            httpServer.start();
            closeables.add(httpServer);
        }

        housekeeping = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().name("housekeeping-" + id).daemon(true).factory());
        housekeeping.scheduleWithFixedDelay(this::expireConsumers, 1, 1, TimeUnit.SECONDS);
        housekeeping.scheduleWithFixedDelay(this::adoptLegacyTopics, 2, 5, TimeUnit.SECONDS);
        closeables.add(housekeeping::shutdownNow);

        started = true;
        events.info(EventLog.Category.BROKER, "BROKER_STARTED",
                "Broker " + id + " started (metadata version " + metadataManager.version() + ")");
        return this;
    }

    /** Registers topics found on disk that predate cluster metadata, once a controller is available. */
    private void adoptLegacyTopics() {
        Map<String, Integer> pending = replicaManager.pendingLegacyTopics();
        if (pending.isEmpty() || controller.currentControllerId() == null) {
            return;
        }
        pending.forEach((topic, partitions) -> {
            if (metadataManager.current().topic(topic) != null) {
                return;
            }
            try {
                var payload = interBrokerClient.json().createObjectNode()
                        .put("topic", topic)
                        .put("partitions", partitions)
                        .put("brokerId", config.brokerId());
                controller.submit("ADOPT_TOPIC", payload);
            } catch (BrokerException e) {
                log.warn("Could not register local topic {}: {}", topic, e.getMessage());
            }
        });
    }

    private void expireConsumers() {
        try {
            groupManager.expireInactiveMembers();
        } catch (RuntimeException e) {
            log.error("Consumer expiry failed", e);
        }
    }

    public BrokerStatusReport statusReport() {
        List<BrokerStatusReport.GroupReport> groups = new ArrayList<>();
        for (ConsumerGroupManager.GroupSnapshot snapshot : groupManager.snapshots()) {
            Map<String, Map<Integer, Long>> committed;
            try {
                committed = offsetManager.getGroupOffsets(snapshot.groupId());
            } catch (IOException e) {
                committed = Map.of();
            }
            groups.add(new BrokerStatusReport.GroupReport(
                    snapshot.groupId(), config.brokerId(), snapshot.generation(), groupManager.sessionTimeoutMs(),
                    snapshot.members(), snapshot.topics(), snapshot.assignments(), committed, snapshot.history()));
        }
        return new BrokerStatusReport(
                config.brokerId(),
                System.currentTimeMillis(),
                startedAt,
                controller.isActive(),
                controller.currentControllerId(),
                metadataManager.version(),
                stats.totals(),
                stats.history(120),
                replicaManager.statuses(),
                groups,
                events.recent(300)
        );
    }

    // ------------------------------------------------------------------ accessors

    public BrokerConfig config() {
        return config;
    }

    public String brokerId() {
        return config.brokerId();
    }

    public long startedAt() {
        return startedAt;
    }

    public EventLog events() {
        return events;
    }

    public BrokerStats stats() {
        return stats;
    }

    public TopicManager topicManager() {
        return topicManager;
    }

    public MetadataManager metadataManager() {
        return metadataManager;
    }

    public BrokerRegistry registry() {
        return registry;
    }

    public InterBrokerClient interBrokerClient() {
        return interBrokerClient;
    }

    public ClusterController controller() {
        return controller;
    }

    public ReplicaManager replicaManager() {
        return replicaManager;
    }

    public ConsumerGroupManager groupManager() {
        return groupManager;
    }

    public OffsetManager offsetManager() {
        return offsetManager;
    }

    public Producer producer() {
        return producer;
    }

    public Consumer consumer() {
        return consumer;
    }

    public TopicAdmin topicAdmin() {
        return topicAdmin;
    }

    public HeartbeatMonitor heartbeatMonitor() {
        return heartbeatMonitor;
    }

    /** The management HTTP server, or null when this broker has no {@code http-port}. */
    public ManagementHttpServer httpServer() {
        return httpServer;
    }

    @Override
    public synchronized void close() {
        for (int i = closeables.size() - 1; i >= 0; i--) {
            try {
                closeables.get(i).close();
            } catch (Exception e) {
                log.warn("Error during shutdown: {}", e.getMessage());
            }
        }
        closeables.clear();
        started = false;
        log.info("Broker {} stopped", config.brokerId());
    }
}
