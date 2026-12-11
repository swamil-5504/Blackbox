package org.blackbox.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.blackbox.TestCluster;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;

import static org.blackbox.TestCluster.await;
import static org.junit.jupiter.api.Assertions.*;

class ManagementHttpServerTest {

    @TempDir
    Path dir;

    private TestCluster cluster;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final ObjectMapper json = new ObjectMapper();

    @AfterEach
    void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    private record Reply(int status, JsonNode body) {
    }

    private Reply call(String brokerId, String method, String path, String body) throws Exception {
        int port = cluster.clusterConfig().getBroker(brokerId).httpPort();
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(15));
        request.method(method, body == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body));
        if (body != null) {
            request.header("Content-Type", "application/json");
        }
        HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        return new Reply(response.statusCode(), response.body().isEmpty() ? null : json.readTree(response.body()));
    }

    @Test
    void servesClusterViewsAndTopicLifecycle() throws Exception {
        cluster = TestCluster.start(dir, 3);

        Reply health = call("broker-1", "GET", "/api/health", null);
        assertEquals(200, health.status());
        assertEquals("UP", health.body().path("status").asText());
        assertEquals(cluster.controllerId(), health.body().path("controller").asText());

        Reply created = call("broker-2", "POST", "/api/topics",
                "{\"name\":\"payments\",\"partitions\":2,\"replicationFactor\":3}");
        assertEquals(201, created.status(), created.body().toString());
        assertEquals(2, created.body().path("partitionCount").asInt());

        Reply duplicate = call("broker-2", "POST", "/api/topics", "{\"name\":\"payments\",\"partitions\":2}");
        assertEquals(409, duplicate.status());
        assertEquals("TOPIC_ALREADY_EXISTS", duplicate.body().path("errorCode").asText());

        cluster.awaitMetadataConverged();

        // Publish through any broker; the producer forwards to the partition leader.
        for (int i = 0; i < 5; i++) {
            Reply published = call("broker-3", "POST", "/api/topics/payments/messages",
                    "{\"partition\":0,\"key\":\"k\",\"value\":\"v-" + i + "\",\"acks\":\"all\"}");
            assertEquals(200, published.status(), published.body().toString());
            assertEquals(i, published.body().path("offset").asLong());
        }

        Reply fetched = call("broker-1", "GET", "/api/topics/payments/partitions/0/messages?offset=1&limit=10", null);
        assertEquals(200, fetched.status(), fetched.body().toString());
        assertEquals(4, fetched.body().path("messages").size());
        assertEquals("v-1", fetched.body().path("messages").get(0).path("value").asText());

        Reply topic = call("broker-1", "GET", "/api/topics/payments", null);
        assertEquals(5, topic.body().path("partitions").get(0).path("highWatermark").asLong());

        Reply view = call("broker-1", "GET", "/api/cluster", null);
        assertEquals(3, view.body().path("brokers").size());
        assertEquals(0, view.body().path("offlinePartitions").asInt());

        Reply status = call("broker-1", "GET", "/api/cluster/status", null);
        assertEquals(200, status.status());
        for (String id : cluster.running().keySet()) {
            assertEquals(id, status.body().path("brokers").path(id).path("brokerId").asText());
            assertFalse(status.body().path("brokers").path(id).has("error"), id + " report");
        }

        Reply metrics = call("broker-1", "GET", "/api/metrics?seconds=10", null);
        assertEquals(10, metrics.body().path("history").size());

        Reply events = call("broker-1", "GET", "/api/events?limit=5", null);
        assertTrue(events.body().isArray() && events.body().size() <= 5);

        Reply deleted = call("broker-1", "DELETE", "/api/topics/payments", null);
        assertEquals(200, deleted.status(), deleted.body().toString());
        assertEquals(404, call("broker-1", "GET", "/api/topics/payments", null).status());
    }

    @Test
    void reportsErrorsAndUnreachablePeers() throws Exception {
        cluster = TestCluster.start(dir, 3);

        assertEquals(404, call("broker-1", "GET", "/api/nothing", null).status());

        int port = cluster.clusterConfig().getBroker("broker-1").httpPort();
        HttpResponse<String> page = http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, page.statusCode());
        assertTrue(page.headers().firstValue("Content-Type").orElse("").startsWith("text/html"));
        assertTrue(page.body().contains("BLACKBOX"));
        var script = java.util.regex.Pattern.compile("src=\"\\./(assets/[^\"]+\\.js)\"").matcher(page.body());
        assertTrue(script.find(), "index.html references its bundle");
        HttpResponse<String> bundle = http.send(HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + port + "/" + script.group(1))).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, bundle.statusCode());
        assertTrue(bundle.headers().firstValue("Content-Type").orElse("").startsWith("text/javascript"));
        HttpResponse<String> traversal = http.send(HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + port + "/..%2F..%2Fconfig%2Fcluster.properties")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(404, traversal.statusCode());
        assertEquals(405, call("broker-1", "DELETE", "/api/health", null).status());

        Reply invalid = call("broker-1", "POST", "/api/topics", "{\"partitions\":1}");
        assertEquals(400, invalid.status());
        assertEquals("INVALID_REQUEST", invalid.body().path("errorCode").asText());

        Reply malformed = call("broker-1", "POST", "/api/topics", "{not json");
        assertEquals(400, malformed.status());

        Reply missing = call("broker-1", "GET", "/api/topics/absent/partitions/0/messages", null);
        assertEquals(404, missing.status());
        assertEquals("UNKNOWN_TOPIC", missing.body().path("errorCode").asText());

        String stopped = cluster.controllerId().equals("broker-3") ? "broker-2" : "broker-3";
        cluster.stopBroker(stopped);
        await("peer marked unavailable",
                () -> !cluster.broker("broker-1").registry().isAlive(stopped), 10_000);
        Reply status = call("broker-1", "GET", "/api/cluster/status", null);
        assertEquals(200, status.status());
        assertTrue(status.body().path("brokers").path(stopped).has("error"));
    }
}
