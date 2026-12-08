/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;

import io.prometheus.metrics.config.EscapingScheme;
import io.prometheus.metrics.expositionformats.PrometheusTextFormatWriter;
import io.prometheus.metrics.model.snapshots.InfoSnapshot;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import io.strimzi.sova.metrics.MetricSnapshot.ConsumerGroupStateKey;
import io.strimzi.sova.metrics.MetricSnapshot.ConsumerGroupTopicKey;
import io.strimzi.sova.metrics.MetricSnapshot.ConsumerGroupTopicPartitionKey;
import io.strimzi.sova.metrics.MetricSnapshot.PartitionMetrics;
import io.strimzi.sova.perf.utils.SyntheticSnapshot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class SnapshotTextWriterTest {
    private static final InfoSnapshot BUILD_INFO =
            MetricsSnapshotRenderer.buildInfo(BuildInfo.load());

    @Test
    void writesWhatTheLibraryWritesForEveryFamily() throws IOException {
        // Names needing escaping and non-ASCII text, values in every formatting range
        String group = "group \"quoted\" \\ back\nline";
        String topic = "tópic-ü";
        MetricSnapshot snapshot = TestSnapshots.builder()
                .brokerCount(3)
                .brokerAddresses(Map.of("0", "broker-0:9092", "1", "broker-1:9092"))
                .topicPartitionCounts(Map.of(topic, 2, "plain", 1))
                .partitions(Map.of(
                        new TopicPartition(topic, 0), new PartitionMetrics(0, 3, 3, true, false),
                        new TopicPartition(topic, 1), new PartitionMetrics(-1, 3, 1, false, true),
                        new TopicPartition("plain", 0), new PartitionMetrics(2, 1, 1, true, false)))
                .currentOffsets(Map.of(
                        new TopicPartition(topic, 0), 12_345_678_901L,
                        new TopicPartition(topic, 1), 0L,
                        new TopicPartition("plain", 0), 9_999_999L))
                .oldestOffsets(Map.of(new TopicPartition(topic, 0), 10_000_000L))
                .members(Map.of(group, 4, "empty", 0))
                .groupOffsets(Map.of(
                        new ConsumerGroupTopicPartitionKey(group, topic, "0"), 12_345_670_000L,
                        new ConsumerGroupTopicPartitionKey(group, topic, "1"), -1L))
                .groupOffsetSums(Map.of(new ConsumerGroupTopicKey(group, topic), 12_345_670_000L))
                .lags(Map.of(
                        new ConsumerGroupTopicPartitionKey(group, topic, "0"), 8_901L,
                        new ConsumerGroupTopicPartitionKey(group, topic, "1"), -1L,
                        new ConsumerGroupTopicPartitionKey("empty", "plain", "0"), -42L))
                .lagSums(Map.of(new ConsumerGroupTopicKey(group, topic), 8_901L))
                .states(Map.of(
                        new ConsumerGroupStateKey(group, "Stable"), true,
                        new ConsumerGroupStateKey(group, "Empty"), false,
                        new ConsumerGroupStateKey("empty", "Empty"), true))
                .collectedAtMs(1_796_240_552_727L)
                .build();

        assertSameFamilies(library(snapshot), direct(snapshot));
    }

    @Test
    void omitsFamiliesWithoutSeriesAsTheLibraryDoes() throws IOException {
        MetricSnapshot snapshot = TestSnapshots.builder()
                .states(Map.of(new ConsumerGroupStateKey("g", "Stable"), false))
                .build();

        String direct = direct(snapshot);
        assertSameFamilies(library(snapshot), direct);
        assertFalse(direct.contains("kafka_consumergroup_state"), direct);
        assertFalse(direct.contains("kafka_consumergroup_lag"), direct);
    }

    @Test
    void writesEachEscapedCharacterAndValuesLongerThanTheBufferAsTheLibraryDoes() throws IOException {
        // Longer than the writer's 64 KiB buffer, so it is written past the buffer
        String longTopic = "t".repeat(70_000);
        MetricSnapshot snapshot = TestSnapshots.builder()
                .lags(Map.of(
                        new ConsumerGroupTopicPartitionKey("back\\slash", "plain", "0"), 1L,
                        new ConsumerGroupTopicPartitionKey("double\"quote", "plain", "0"), 2L,
                        new ConsumerGroupTopicPartitionKey("line\nfeed", "plain", "0"), 3L,
                        new ConsumerGroupTopicPartitionKey("group", longTopic, "0"), 4L))
                .build();

        assertSameFamilies(library(snapshot), direct(snapshot));
    }

    @Test
    void writesWhatTheLibraryWritesForALargeSnapshot() throws IOException {
        MetricSnapshot snapshot = SyntheticSnapshot.issue38(20);

        assertSameFamilies(library(snapshot), direct(snapshot));
    }

    @Test
    void formatsLongsAsDoubleToStringDoes() {
        List<Long> values = new ArrayList<>(List.of(0L, 1L, -1L, 9L, 10L, 100L, 9_999_999L, -9_999_999L,
                10_000_000L, -10_000_000L, 10_000_001L, 12_345_678L, 100_000_000L, 120_000_000_000L,
                (1L << 53) - 1, 1L << 53, (1L << 53) + 1, -(1L << 53), -(1L << 53) - 1,
                Long.MAX_VALUE, Long.MIN_VALUE + 1, Long.MIN_VALUE));
        Random random = new Random(7);
        for (int digits = 1; digits <= 19; digits++) {
            long bound = (long) Math.pow(10, Math.min(digits, 18));
            for (int i = 0; i < 2_000; i++) {
                long value = Math.floorMod(random.nextLong(), bound);
                values.add(value);
                values.add(-value);
                // Trailing zeros, which the scientific form drops
                values.add(value / 1000 * 1000);
            }
        }

        byte[] buffer = new byte[32];
        for (long value : values) {
            int end = SnapshotTextWriter.formatAsDouble(value, buffer, 0);
            assertEquals(Double.toString((double) value), new String(buffer, 0, end, StandardCharsets.US_ASCII),
                    "formatting " + value);
        }
    }

    private static String library(MetricSnapshot snapshot) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        PrometheusTextFormatWriter.create().write(out, MetricsSnapshotRenderer.from(snapshot, BUILD_INFO),
                EscapingScheme.DEFAULT);
        return out.toString(StandardCharsets.UTF_8);
    }

    private static String direct(MetricSnapshot snapshot) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SnapshotTextWriter.write(snapshot, MetricsSnapshotRenderer.sovaFamilies(snapshot, BUILD_INFO), out);
        return out.toString(StandardCharsets.UTF_8);
    }

    /**
     * The same families in the same order, each with the same header and the same series; the
     * order of the series within a family may differ.
     */
    private static void assertSameFamilies(String expected, String actual) {
        assertEquals(families(expected), families(actual));
    }

    private static List<List<String>> families(String text) {
        List<List<String>> families = new ArrayList<>();
        List<String> current = null;

        for (String line : text.split("\n", -1)) {
            if (line.startsWith("# HELP") || current == null) {
                current = new ArrayList<>();
                families.add(current);
            }
            current.add(line);
        }

        for (List<String> family : families) {
            // The two header lines stay first
            int headerLines = Math.min(2, family.size());
            Collections.sort(family.subList(headerLines, family.size()));
        }

        return families;
    }
}
