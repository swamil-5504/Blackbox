package org.blackbox.broker;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.blackbox.cluster.ClusterController;
import org.blackbox.cluster.ClusterMetadata;
import org.blackbox.cluster.InterBrokerClient;
import org.blackbox.cluster.MetadataManager;
import org.blackbox.cluster.TopicMetadata;
import org.blackbox.common.BrokerException;
import org.blackbox.common.ErrorCode;
import org.blackbox.topic.TopicManager;

import java.util.function.Predicate;

/**
 * Topic administration for client-facing APIs. Requests are executed by the
 * controller; the call returns once this broker's metadata reflects the change,
 * so a client can use the topic immediately through the same broker.
 */
public class TopicAdmin {

    private static final long PROPAGATION_TIMEOUT_MS = 5_000;

    private final BrokerConfig config;
    private final MetadataManager metadataManager;
    private final ClusterController controller;
    private final InterBrokerClient client;

    public TopicAdmin(BrokerConfig config, MetadataManager metadataManager, ClusterController controller, InterBrokerClient client) {
        this.config = config;
        this.metadataManager = metadataManager;
        this.controller = controller;
        this.client = client;
    }

    /**
     * @param replicationFactor null for the configured default (capped at the cluster size)
     */
    public TopicMetadata createTopic(String name, int partitions, Integer replicationFactor) {
        TopicManager.validateTopicName(name);
        int rf = replicationFactor != null
                ? replicationFactor
                : Math.min(config.defaultReplicationFactor(), config.cluster().getBrokers().size());
        ObjectNode payload = client.json().createObjectNode()
                .put("topic", name)
                .put("partitions", partitions)
                .put("replicationFactor", rf);
        controller.submit("CREATE_TOPIC", payload);
        awaitMetadata(metadata -> metadata.topic(name) != null);
        return metadataManager.requireTopic(name);
    }

    public void deleteTopic(String name) {
        metadataManager.requireTopic(name);
        ObjectNode payload = client.json().createObjectNode().put("topic", name);
        controller.submit("DELETE_TOPIC", payload);
        awaitMetadata(metadata -> metadata.topic(name) == null);
    }

    private void awaitMetadata(Predicate<ClusterMetadata> condition) {
        long deadline = System.currentTimeMillis() + PROPAGATION_TIMEOUT_MS;
        while (!condition.test(metadataManager.current())) {
            if (System.currentTimeMillis() > deadline) {
                throw new BrokerException(ErrorCode.REQUEST_TIMED_OUT,
                        "The change was accepted by the controller but has not reached this broker yet");
            }
            String controllerId = controller.currentControllerId();
            if (controllerId != null && !controllerId.equals(config.brokerId())) {
                try {
                    metadataManager.apply(client.getTopicMetadata(controllerId), controllerId);
                } catch (Exception ignored) {
                    // retry until the deadline
                }
            }
            if (!condition.test(metadataManager.current())) {
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new BrokerException(ErrorCode.REQUEST_TIMED_OUT, "Interrupted");
                }
            }
        }
    }
}
