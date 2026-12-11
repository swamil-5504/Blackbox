package org.blackbox.cluster;

import org.blackbox.events.EventLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Periodically pings every configured peer over the inter-broker protocol.
 *
 * <ul>
 *     <li>A successful PING marks the peer ALIVE and reports its metadata version.
 *     If the peer has newer cluster metadata, it is pulled and applied.</li>
 *     <li>A peer that has not answered for the broker session timeout becomes
 *     UNAVAILABLE. Each failed ping is a reconnection attempt, because the
 *     next request opens a fresh connection.</li>
 *     <li>Broker endpoint metadata is exchanged when a peer (re)appears and
 *     periodically afterwards.</li>
 * </ul>
 */
public class HeartbeatMonitor implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(HeartbeatMonitor.class);
    private static final int BROKER_METADATA_SYNC_EVERY = 15;

    private final String localBrokerId;
    private final InterBrokerClient client;
    private final BrokerRegistry registry;
    private final ClusterConfig clusterConfig;
    private final MetadataManager metadataManager;
    private final EventLog events;
    private final long intervalMs;
    private final long sessionTimeoutMs;
    private final ScheduledExecutorService scheduler;
    private final Map<String, AtomicLong> beats = new ConcurrentHashMap<>();
    private final Map<String, Boolean> everAlive = new ConcurrentHashMap<>();

    public HeartbeatMonitor(
            String localBrokerId,
            InterBrokerClient client,
            BrokerRegistry registry,
            ClusterConfig clusterConfig,
            MetadataManager metadataManager,
            EventLog events,
            long intervalMs,
            long sessionTimeoutMs
    ) {
        this.localBrokerId = localBrokerId;
        this.client = client;
        this.registry = registry;
        this.clusterConfig = clusterConfig;
        this.metadataManager = metadataManager;
        this.events = events;
        this.intervalMs = intervalMs;
        this.sessionTimeoutMs = sessionTimeoutMs;
        int peers = Math.max(1, clusterConfig.getBrokers().size() - 1);
        this.scheduler = Executors.newScheduledThreadPool(peers, Thread.ofPlatform()
                .name("heartbeat-" + localBrokerId + "-", 0).daemon(true).factory());
    }

    public void start() {
        clusterConfig.getBrokers().forEach((brokerId, address) -> {
            if (brokerId.equals(localBrokerId)) {
                return;
            }
            client.registerPeer(brokerId, address.host(), address.internalPort());
            registry.updateMetadata(new BrokerMetadata(
                    brokerId, clusterConfig.getClusterName(), address.host(),
                    address.port(), address.internalPort(), address.httpPort()
            ));
            beats.put(brokerId, new AtomicLong());
            scheduler.scheduleWithFixedDelay(() -> checkBroker(brokerId), 0, intervalMs, TimeUnit.MILLISECONDS);
        });
        log.info("Heartbeat monitor started (interval {} ms, session timeout {} ms)", intervalMs, sessionTimeoutMs);
    }

    /** Runs one heartbeat round synchronously (used by tests and at startup). */
    public void checkAllNow() {
        for (String brokerId : beats.keySet()) {
            checkBroker(brokerId);
        }
    }

    private void checkBroker(String brokerId) {
        BrokerRegistry.BrokerStatus before = registry.getStatus(brokerId);
        long started = System.nanoTime();
        long peerVersion;
        try {
            peerVersion = client.ping(brokerId);
        } catch (Exception e) {
            registry.markFailure(brokerId, e.getMessage(), sessionTimeoutMs);
            BrokerRegistry.BrokerStatus after = registry.getStatus(brokerId);
            if (before == BrokerRegistry.BrokerStatus.ALIVE && after == BrokerRegistry.BrokerStatus.UNAVAILABLE) {
                events.warn(EventLog.Category.BROKER, "BROKER_UNAVAILABLE",
                        "Broker " + brokerId + " missed heartbeats for " + sessionTimeoutMs + " ms: " + e.getMessage());
            } else {
                log.debug("Heartbeat to {} failed: {}", brokerId, e.getMessage());
            }
            return;
        }
        long latencyMs = (System.nanoTime() - started) / 1_000_000;
        registry.markAlive(brokerId, peerVersion, latencyMs);
        long beat = beats.get(brokerId).incrementAndGet();

        if (before != BrokerRegistry.BrokerStatus.ALIVE) {
            boolean recovered = everAlive.containsKey(brokerId);
            events.info(EventLog.Category.BROKER, recovered ? "BROKER_RECOVERED" : "BROKER_CONNECTED",
                    recovered ? "Broker " + brokerId + " is reachable again" : "Connected to broker " + brokerId);
        }
        everAlive.put(brokerId, true);

        if (before != BrokerRegistry.BrokerStatus.ALIVE || beat % BROKER_METADATA_SYNC_EVERY == 0) {
            synchronizeBrokerMetadata(brokerId);
        }
        if (peerVersion > metadataManager.version()) {
            pullClusterMetadata(brokerId);
        }
    }

    private void synchronizeBrokerMetadata(String remoteBrokerId) {
        try {
            registry.updateMetadata(client.getMetadata(remoteBrokerId));
            List<BrokerMetadata> received = client.getClusterMetadata(remoteBrokerId);
            for (BrokerMetadata metadata : received) {
                if (clusterConfig.getBrokers().containsKey(metadata.brokerId())) {
                    registry.updateMetadata(metadata);
                }
            }
            log.debug("Synchronized broker metadata from {} ({} entries)", remoteBrokerId, received.size());
        } catch (Exception e) {
            log.warn("Broker metadata synchronization with {} failed: {}", remoteBrokerId, e.getMessage());
        }
    }

    private void pullClusterMetadata(String remoteBrokerId) {
        try {
            ClusterMetadata metadata = client.getTopicMetadata(remoteBrokerId);
            metadataManager.apply(metadata, remoteBrokerId);
        } catch (Exception e) {
            log.warn("Cluster metadata pull from {} failed: {}", remoteBrokerId, e.getMessage());
        }
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}
