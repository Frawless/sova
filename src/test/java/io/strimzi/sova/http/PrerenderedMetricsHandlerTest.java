/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.http;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.zip.GZIPInputStream;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.strimzi.sova.metrics.MetricSnapshot;
import io.strimzi.sova.metrics.MetricSnapshot.PartitionMetrics;
import io.strimzi.sova.metrics.MetricsRegistry;
import io.strimzi.sova.metrics.TestSnapshots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@code /metrics} served from the response prepared once per cycle.
 */
class PrerenderedMetricsHandlerTest {
    private static final long RENDER_TIMEOUT_MS = 10_000;

    private MetricsRegistry registry;
    private HttpServers servers;
    private HttpClient client;

    @BeforeEach
    void startServers() throws IOException {
        registry = new MetricsRegistry();
        servers = HttpServers.start(0, 0, registry);
        client = HttpClient.newHttpClient();
    }

    @AfterEach
    void stopServers() {
        servers.close();
    }

    @Test
    void gzipScrapeServesThePreparedKafkaSeriesAndLiveProcessSeries() throws Exception {
        publishAndAwaitRender(snapshotForTopic("livetopic", 1_000L));

        HttpResponse<byte[]> response = get("gzip");

        assertEquals(200, response.statusCode());
        assertEquals("gzip", response.headers().firstValue("Content-Encoding").orElse(""));
        assertEquals(response.body().length, response.headers().firstValueAsLong("Content-Length").orElse(-1));
        // Two gzip members; GZIPInputStream, like Prometheus' Go reader, decodes them as one stream
        String body = gunzip(response.body());
        assertTrue(body.contains("kafka_topic_partition_current_offset{partition=\"0\",topic=\"livetopic\"} 100"), body);
        assertTrue(body.contains("sova_build_info"), body);
        assertTrue(body.contains("sova_collection_failures_total"), body);
        assertTrue(body.contains("sova_render_duration_seconds"), body);
        assertTrue(body.contains("jvm_memory_used_bytes"), body);
    }

    @Test
    void plainScrapeServesTheSameTextAsGzip() throws Exception {
        publishAndAwaitRender(snapshotForTopic("livetopic", 1_000L));

        HttpResponse<byte[]> plain = get(null);

        assertEquals(200, plain.statusCode());
        assertFalse(plain.headers().firstValue("Content-Encoding").isPresent());
        String text = new String(plain.body(), StandardCharsets.UTF_8);
        assertEquals(plain.body().length, plain.headers().firstValueAsLong("Content-Length").orElse(-1));
        assertEquals(kafkaLines(gunzip(get("gzip").body())), kafkaLines(text));
    }

    @Test
    void servesTheLatestCycleOnly() throws Exception {
        publishAndAwaitRender(snapshotForTopic("gonetopic", 1_000L));
        publishAndAwaitRender(snapshotForTopic("livetopic", 2_000L));

        String body = gunzip(get("gzip").body());

        assertTrue(body.contains("livetopic"), body);
        assertFalse(body.contains("gonetopic"), body);
    }

    @Test
    void gzipIsServedWhenListedAmongOtherCodings() throws Exception {
        publishAndAwaitRender(snapshotForTopic("livetopic", 1_000L));

        assertEquals("gzip", get("br, GZIP;q=0.5").headers().firstValue("Content-Encoding").orElse(""));
        assertFalse(get("br, deflate").headers().firstValue("Content-Encoding").isPresent());
    }

    @Test
    void gzipIsNotServedWhenRefusedWithQualityZero() throws Exception {
        publishAndAwaitRender(snapshotForTopic("livetopic", 1_000L));

        HttpResponse<byte[]> refused = get("gzip;q=0");
        assertFalse(refused.headers().firstValue("Content-Encoding").isPresent());
        String text = new String(refused.body(), StandardCharsets.UTF_8);
        assertTrue(text.contains("topic=\"livetopic\""), refused.statusCode() + " " + text);
        assertFalse(get("identity, gzip; Q=0.0").headers().firstValue("Content-Encoding").isPresent());
        assertFalse(get("gzip;q=x").headers().firstValue("Content-Encoding").isPresent());
        assertEquals("gzip", get("gzip;q=0.001").headers().firstValue("Content-Encoding").orElse(""));
    }

    @Test
    void headAnswersWithTheHeadersOnly() throws Exception {
        publishAndAwaitRender(snapshotForTopic("livetopic", 1_000L));

        HttpResponse<byte[]> gzip = head("gzip");
        HttpResponse<byte[]> plain = head(null);

        assertEquals(200, gzip.statusCode());
        assertEquals("gzip", gzip.headers().firstValue("Content-Encoding").orElse(""));
        assertEquals(0, gzip.body().length);
        assertEquals(200, plain.statusCode());
        assertFalse(plain.headers().firstValue("Content-Encoding").isPresent());
        assertEquals(0, plain.body().length);
    }

    @Test
    void rejectsOtherMethods() throws Exception {
        HttpResponse<Void> response = client.send(
            HttpRequest.newBuilder(metricsUri()).POST(HttpRequest.BodyPublishers.noBody()).build(),
            HttpResponse.BodyHandlers.discarding());

        assertEquals(405, response.statusCode());
    }

    private HttpResponse<byte[]> get(String acceptEncoding) throws Exception {
        return send("GET", acceptEncoding);
    }

    private HttpResponse<byte[]> head(String acceptEncoding) throws Exception {
        return send("HEAD", acceptEncoding);
    }

    private HttpResponse<byte[]> send(String method, String acceptEncoding) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(metricsUri()).method(method, HttpRequest.BodyPublishers.noBody());
        if (acceptEncoding != null) {
            request.header("Accept-Encoding", acceptEncoding);
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private URI metricsUri() {
        return URI.create("http://localhost:" + servers.getMetricsPort() + "/metrics");
    }

    private void publishAndAwaitRender(MetricSnapshot snapshot) throws InterruptedException {
        registry.update(snapshot);
        long deadline = System.currentTimeMillis() + RENDER_TIMEOUT_MS;
        while (registry.rendered().collectedAtMs() != snapshot.collectedAtMs()) {
            assertTrue(System.currentTimeMillis() < deadline, "the cycle was not rendered in time");
            Thread.sleep(10);
        }
    }

    private static String gunzip(byte[] gzip) throws IOException {
        try (InputStream in = new GZIPInputStream(new ByteArrayInputStream(gzip))) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static String kafkaLines(String body) {
        return String.join("\n", body.lines().filter(l -> l.startsWith("kafka_")).toList());
    }

    private static MetricSnapshot snapshotForTopic(String topic, long collectedAtMs) {
        TopicPartition tp = new TopicPartition(topic, 0);
        return TestSnapshots.builder()
            .brokerCount(1)
            .brokerAddresses(Map.of("0", "broker0:9092"))
            .topicPartitionCounts(Map.of(topic, 1))
            .partitions(Map.of(tp, new PartitionMetrics(0, 1, 1, true, false)))
            .currentOffsets(Map.of(tp, 100L))
            .oldestOffsets(Map.of(tp, 0L))
            .collectedAtMs(collectedAtMs)
            .build();
    }
}
