/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.ToLongFunction;

import io.prometheus.metrics.config.EscapingScheme;
import io.prometheus.metrics.expositionformats.PrometheusTextFormatWriter;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import org.apache.kafka.common.TopicPartition;

import io.strimzi.sova.metrics.MetricSnapshot.ConsumerGroupStateKey;
import io.strimzi.sova.metrics.MetricSnapshot.ConsumerGroupTopicKey;
import io.strimzi.sova.metrics.MetricSnapshot.ConsumerGroupTopicPartitionKey;
import io.strimzi.sova.metrics.MetricSnapshot.PartitionMetrics;

/**
 * Writes the Kafka families of one {@link MetricSnapshot} in the Prometheus text format, straight
 * from the snapshot's maps.
 *
 * <p>This is the pre-rendered path's replacement for {@link MetricsSnapshotRenderer#from}
 * followed by the client library's text writer. The library builds an object per series (labels,
 * data point), validates every label name, and sorts every family before writing a byte; on a
 * cluster with millions of series that is most of the render time and close to a gigabyte of
 * heap. Here the label names are constants and the map keys are unique by construction, so none
 * of that is needed.
 *
 * <p>The output is the library's, line for line: the same families in the same order (sorted by
 * name), the same help texts, label order and escaping, and the values formatted as
 * {@link Double#toString(double)} formats them, so {@code 1.0} and {@code 1.23456789E8}. Only the
 * order of the series within a family differs, which Prometheus does not care about. The metric
 * names, help strings and label names are the same contract with dashboards and alerts as in
 * {@link MetricsSnapshotRenderer}.
 */
final class SnapshotTextWriter {
    private static final int BUFFER = 1 << 16;
    /** Below this magnitude {@link Double#toString(double)} writes a long as its digits and ".0". */
    private static final long PLAIN_LIMIT = 10_000_000L;
    /** Up to this magnitude a long converts to a double exactly. */
    private static final long EXACT_LIMIT = 1L << 53;

    private static final byte[] CONSUMERGROUP_PARTITION = ascii("\",partition=\"");
    private static final byte[] PARTITION_TOPIC = ascii("\",topic=\"");
    private static final byte[] CONSUMERGROUP_TOPIC = ascii("\",topic=\"");
    private static final byte[] CONSUMERGROUP_STATE = ascii("\",state=\"");
    private static final byte[] ADDRESS_ID = ascii("\",id=\"");
    private static final byte[] LABELS_END = ascii("\"} ");

    private final OutputStream out;
    private final byte[] buffer = new byte[BUFFER];
    private int position;
    /** Label values already escaped and encoded; topic, group and partition names repeat a lot. */
    private final Map<String, byte[]> labelValues = new HashMap<>();

    private SnapshotTextWriter(OutputStream out) {
        this.out = out;
    }

    /**
     * Writes every Kafka family of the snapshot, then the given families with the library's
     * writer.
     *
     * @param s        the collected values for one cycle
     * @param trailing families that sort after the Kafka ones, written by the library
     * @param out      where to write; not closed
     * @throws IOException if writing to {@code out} fails
     */
    static void write(MetricSnapshot s, MetricSnapshots trailing, OutputStream out) throws IOException {
        SnapshotTextWriter writer = new SnapshotTextWriter(out);
        writer.writeFamilies(s);
        writer.flush();
        PrometheusTextFormatWriter.create().write(out, trailing, EscapingScheme.DEFAULT);
    }

    private void writeFamilies(MetricSnapshot s) throws IOException {
        // In name order, as the library sorts families
        family("kafka_broker_info", "Information about the Kafka Broker.", s.brokerAddresses().entrySet(),
            "address", (id, address) -> {
                labelValue(address);
                write(ADDRESS_ID);
                labelValue(id);
            }, address -> 1);
        header("kafka_brokers", "Number of Brokers in the Kafka Cluster.");
        write(ascii("kafka_brokers "));
        value(s.brokerCount());
        family("kafka_consumergroup_current_offset", "Current Offset of a ConsumerGroup at Topic/Partition.",
            byGroupAndTopic(s.consumerGroupCurrentOffsets()), "consumergroup", this::groupTopicPartition, Long::longValue);
        family("kafka_consumergroup_current_offset_sum", "Current Offset of a ConsumerGroup at Topic for all partitions.",
            s.consumerGroupCurrentOffsetSums().entrySet(), "consumergroup", this::groupTopic, Long::longValue);
        family("kafka_consumergroup_lag", "Current Approximate Lag of a ConsumerGroup at Topic/Partition.",
            byGroupAndTopic(s.consumerGroupLags()), "consumergroup", this::groupTopicPartition, Long::longValue);
        family("kafka_consumergroup_lag_sum", "Current Approximate Lag of a ConsumerGroup at Topic for all partitions.",
            s.consumerGroupLagSums().entrySet(), "consumergroup", this::groupTopic, Long::longValue);
        family("kafka_consumergroup_members", "Amount of members in a consumer group.",
            s.consumerGroupMembers().entrySet(), "consumergroup", (group, members) -> labelValue(group), Integer::longValue);
        groupStates(s.consumerGroupStates());
        Collection<Map.Entry<TopicPartition, PartitionMetrics>> partitions = byTopic(s.partitions());
        family("kafka_topic_partition_current_offset", "Current Offset of a Broker at Topic/Partition.",
            byTopic(s.currentOffsets()), "partition", this::topicPartition, Long::longValue);
        family("kafka_topic_partition_in_sync_replica", "Number of In-Sync Replicas for this Topic/Partition.",
            partitions, "partition", this::topicPartition, PartitionMetrics::isr);
        family("kafka_topic_partition_leader", "Leader Broker ID of this Topic/Partition.",
            partitions, "partition", this::topicPartition, PartitionMetrics::leader);
        family("kafka_topic_partition_leader_is_preferred", "1 if Topic/Partition is using the Preferred Broker.",
            partitions, "partition", this::topicPartition, pm -> pm.leaderIsPreferred() ? 1 : 0);
        family("kafka_topic_partition_oldest_offset", "Oldest Offset of a Broker at Topic/Partition.",
            byTopic(s.oldestOffsets()), "partition", this::topicPartition, Long::longValue);
        family("kafka_topic_partition_replicas", "Number of Replicas for this Topic/Partition.",
            partitions, "partition", this::topicPartition, PartitionMetrics::replicas);
        family("kafka_topic_partition_under_replicated_partition", "1 if Topic/Partition is under Replicated.",
            partitions, "partition", this::topicPartition, pm -> pm.underReplicated() ? 1 : 0);
        family("kafka_topic_partitions", "Number of partitions for this Topic.",
            s.topicPartitionCounts().entrySet(), "topic", (topic, count) -> labelValue(topic), Integer::longValue);
    }

    /** Writes the labels of one series after its first label's opening quote, not the closing one. */
    @FunctionalInterface
    private interface LabelsWriter<K, V> {
        void write(K key, V value) throws IOException;
    }

    /**
     * Writes one family, one series per entry; nothing at all without entries, as the library
     * omits a family without data points.
     *
     * @param firstLabel the alphabetically first label name, which opens the braces
     */
    private <K, V> void family(String name, String help, Collection<Map.Entry<K, V>> entries, String firstLabel,
            LabelsWriter<K, V> labels, ToLongFunction<V> valueOf) throws IOException {
        if (entries.isEmpty()) {
            return;
        }
        header(name, help);
        byte[] prefix = ascii(name + "{" + firstLabel + "=\"");
        for (Map.Entry<K, V> entry : entries) {
            write(prefix);
            labels.write(entry.getKey(), entry.getValue());
            write(LABELS_END);
            value(valueOf.applyAsLong(entry.getValue()));
        }
    }

    /**
     * The entries of a group+topic+partition map with each group and topic's partitions next to
     * each other. In hash order, neighbouring lines rarely share their labels, and the body
     * compresses about a fifth worse; sorting, as the library does, would cost far more than this
     * one pass.
     */
    private static <V> Collection<Map.Entry<ConsumerGroupTopicPartitionKey, V>> byGroupAndTopic(
            Map<ConsumerGroupTopicPartitionKey, V> source) {
        return grouped(source, key -> new ConsumerGroupTopicKey(key.group(), key.topic()));
    }

    /** The entries of a topic+partition map with each topic's partitions next to each other. */
    private static <V> Collection<Map.Entry<TopicPartition, V>> byTopic(Map<TopicPartition, V> source) {
        return grouped(source, TopicPartition::topic);
    }

    private static <K, V> Collection<Map.Entry<K, V>> grouped(Map<K, V> source, Function<K, Object> bucketOf) {
        Map<Object, List<Map.Entry<K, V>>> buckets = new LinkedHashMap<>();
        for (Map.Entry<K, V> entry : source.entrySet()) {
            buckets.computeIfAbsent(bucketOf.apply(entry.getKey()), b -> new ArrayList<>()).add(entry);
        }
        List<Map.Entry<K, V>> entries = new ArrayList<>(source.size());
        for (List<Map.Entry<K, V>> bucket : buckets.values()) {
            entries.addAll(bucket);
        }
        return entries;
    }

    /** {@code kafka_consumergroup_state}: one series per state flagged true, always valued 1. */
    private void groupStates(Map<ConsumerGroupStateKey, Boolean> states) throws IOException {
        Map<ConsumerGroupStateKey, Boolean> present = new HashMap<>();
        for (Map.Entry<ConsumerGroupStateKey, Boolean> entry : states.entrySet()) {
            if (Boolean.TRUE.equals(entry.getValue())) {
                present.put(entry.getKey(), true);
            }
        }
        family("kafka_consumergroup_state", "The state of a consumer group.", present.entrySet(), "consumergroup",
            (key, flag) -> {
                labelValue(key.group());
                write(CONSUMERGROUP_STATE);
                labelValue(key.state());
            }, flag -> 1);
    }

    private void groupTopicPartition(ConsumerGroupTopicPartitionKey key, Long value) throws IOException {
        labelValue(key.group());
        write(CONSUMERGROUP_PARTITION);
        labelValue(key.partition());
        write(PARTITION_TOPIC);
        labelValue(key.topic());
    }

    private void groupTopic(ConsumerGroupTopicKey key, Long value) throws IOException {
        labelValue(key.group());
        write(CONSUMERGROUP_TOPIC);
        labelValue(key.topic());
    }

    private <V> void topicPartition(TopicPartition tp, V value) throws IOException {
        ensure(20);
        position = digits(tp.partition(), buffer, position);
        write(PARTITION_TOPIC);
        labelValue(tp.topic());
    }

    private void header(String name, String help) throws IOException {
        write(ascii("# HELP " + name + " " + help + "\n# TYPE " + name + " gauge\n"));
    }

    private void labelValue(String value) throws IOException {
        byte[] bytes = labelValues.get(value);
        if (bytes == null) {
            bytes = escape(value).getBytes(StandardCharsets.UTF_8);
            labelValues.put(value, bytes);
        }
        write(bytes);
    }

    /**
     * Escapes a label value as the text format requires: backslash, double quote and line feed.
     *
     * @param value the label value
     * @return the escaped value
     */
    static String escape(String value) {
        if (value.indexOf('\\') < 0 && value.indexOf('"') < 0 && value.indexOf('\n') < 0) {
            return value;
        }
        StringBuilder sb = new StringBuilder(value.length() + 8);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\\' -> sb.append("\\\\");
                case '"' -> sb.append("\\\"");
                case '\n' -> sb.append("\\n");
                default -> sb.append(c);
            }
        }
        return sb.toString();
    }

    /** Writes a value as {@code Double.toString((double) value)} does, and ends the line. */
    private void value(long value) throws IOException {
        ensure(32);
        position = formatAsDouble(value, buffer, position);
        buffer[position++] = '\n';
    }

    /**
     * Formats a long as {@link Double#toString(double)} formats it converted to a double, without
     * the conversion's cost for the values a snapshot holds.
     *
     * @param value  the value
     * @param target where to write, with room for 25 bytes from {@code offset}
     * @param offset where to start
     * @return the position after the last byte written
     */
    static int formatAsDouble(long value, byte[] target, int offset) {
        if (value > -PLAIN_LIMIT && value < PLAIN_LIMIT) {
            int end = digits(value, target, offset);
            target[end] = '.';
            target[end + 1] = '0';
            return end + 2;
        }
        if (value < -EXACT_LIMIT || value > EXACT_LIMIT) {
            // Rounded on conversion; rare enough to leave to the JDK
            byte[] text = ascii(Double.toString((double) value));
            System.arraycopy(text, 0, target, offset, text.length);
            return offset + text.length;
        }
        // Computerized scientific notation: d.ddd...E<exponent>, trailing zeros dropped
        int position = offset;
        if (value < 0) {
            target[position++] = '-';
        }
        byte[] all = new byte[20];
        int count = digits(Math.abs(value), all, 0);
        int last = count - 1;
        while (all[last] == '0') {
            last--;
        }
        target[position++] = all[0];
        target[position++] = '.';
        if (last == 0) {
            target[position++] = '0';
        } else {
            System.arraycopy(all, 1, target, position, last);
            position += last;
        }
        target[position++] = 'E';
        return digits(count - 1, target, position);
    }

    /**
     * Writes the decimal digits of a value, with a leading minus sign when negative.
     *
     * @param value  any value above {@link Long#MIN_VALUE}
     * @param target where to write, with room for 20 bytes from {@code offset}
     * @param offset where to start
     * @return the position after the last digit
     */
    private static int digits(long value, byte[] target, int offset) {
        int position = offset;
        long rest = value;
        if (rest < 0) {
            target[position++] = '-';
            rest = -rest;
        }
        int start = position;
        do {
            target[position++] = (byte) ('0' + rest % 10);
            rest /= 10;
        } while (rest != 0);
        // Digits came out lowest first
        for (int i = start, j = position - 1; i < j; i++, j--) {
            byte b = target[i];
            target[i] = target[j];
            target[j] = b;
        }
        return position;
    }

    private void write(byte[] bytes) throws IOException {
        if (bytes.length > BUFFER - position) {
            flush();
            if (bytes.length > BUFFER) {
                out.write(bytes);
                return;
            }
        }
        System.arraycopy(bytes, 0, buffer, position, bytes.length);
        position += bytes.length;
    }

    private void ensure(int room) throws IOException {
        if (BUFFER - position < room) {
            flush();
        }
    }

    private void flush() throws IOException {
        out.write(buffer, 0, position);
        position = 0;
    }

    private static byte[] ascii(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
