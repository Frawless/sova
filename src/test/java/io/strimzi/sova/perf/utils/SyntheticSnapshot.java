/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.perf.utils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.apache.kafka.common.TopicPartition;

import io.strimzi.sova.metrics.MetricSnapshot;
import io.strimzi.sova.metrics.MetricSnapshot.ConsumerGroupStateKey;
import io.strimzi.sova.metrics.MetricSnapshot.ConsumerGroupTopicKey;
import io.strimzi.sova.metrics.MetricSnapshot.ConsumerGroupTopicPartitionKey;
import io.strimzi.sova.metrics.MetricSnapshot.PartitionMetrics;

/** Builds large synthetic snapshots, for measuring the render and testing it at scale. */
public final class SyntheticSnapshot {
    private static final int TOPICS = 240;
    private static final int PARTITIONS = 700;
    private static final int TOPICS_PER_GROUP = 2;
    private static final int BROKERS = 12;

    private SyntheticSnapshot() {
    }

    /**
     * A snapshot shaped like the cluster in issue #38: 240 topics of 700 partitions, random topic
     * and group names of a realistic length, and every group committing to every partition of two
     * topics, so 1,400 lag series per group.
     *
     * @param groupCount number of consumer groups; 1800 is the cluster in the issue
     * @return the snapshot
     */
    public static MetricSnapshot issue38(int groupCount) {
        Random random = new Random(42);
        List<String> topics = names(random, "events-", TOPICS);
        List<String> groups = names(random, "consumer-group-", groupCount);

        Map<String, Integer> partitionCounts = new HashMap<>();
        Map<TopicPartition, PartitionMetrics> partitions = new HashMap<>();
        Map<TopicPartition, Long> latest = new HashMap<>();
        Map<TopicPartition, Long> oldest = new HashMap<>();
        for (String topic : topics) {
            partitionCounts.put(topic, PARTITIONS);
            for (int p = 0; p < PARTITIONS; p++) {
                TopicPartition tp = new TopicPartition(topic, p);
                partitions.put(tp, new PartitionMetrics(p % BROKERS, 3, 3, true, false));
                latest.put(tp, 1_000_000L + random.nextInt(1_000_000_000));
                oldest.put(tp, (long) random.nextInt(1_000_000));
            }
        }

        Map<String, Integer> members = new HashMap<>();
        Map<ConsumerGroupStateKey, Boolean> states = new HashMap<>();
        Map<ConsumerGroupTopicPartitionKey, Long> offsets = new HashMap<>();
        Map<ConsumerGroupTopicPartitionKey, Long> lags = new HashMap<>();
        Map<ConsumerGroupTopicKey, Long> offsetSums = new HashMap<>();
        Map<ConsumerGroupTopicKey, Long> lagSums = new HashMap<>();

        for (int g = 0; g < groups.size(); g++) {
            String group = groups.get(g);
            members.put(group, 1 + random.nextInt(10));
            states.put(new ConsumerGroupStateKey(group, "Stable"), true);
            for (int k = 0; k < TOPICS_PER_GROUP; k++) {
                // 7919 is a prime, so a group's topics are scattered rather than neighbours
                String topic = topics.get((int) (((long) g * TOPICS_PER_GROUP + k) * 7919 % TOPICS));
                ConsumerGroupTopicKey groupTopic = new ConsumerGroupTopicKey(group, topic);
                for (int p = 0; p < PARTITIONS; p++) {
                    ConsumerGroupTopicPartitionKey key = new ConsumerGroupTopicPartitionKey(group, topic, String.valueOf(p));
                    long lag = random.nextInt(10_000);
                    long committed = latest.get(new TopicPartition(topic, p)) - lag;
                    offsets.put(key, committed);
                    lags.put(key, lag);
                    offsetSums.merge(groupTopic, committed, Long::sum);
                    lagSums.merge(groupTopic, lag, Long::sum);
                }
            }
        }

        Map<String, String> brokers = new HashMap<>();

        for (int b = 0; b < BROKERS; b++) {
            brokers.put(String.valueOf(b), "broker-" + b + ".kafka.svc:9092");
        }

        return new MetricSnapshot(BROKERS, brokers, partitionCounts, partitions, latest, oldest, members,
                offsets, offsetSums, lags, lagSums, states, System.currentTimeMillis());
    }

    private static List<String> names(Random random, String prefix, int count) {
        List<String> names = new ArrayList<>(count);

        for (int i = 0; i < count; i++) {
            names.add(prefix + Long.toHexString(random.nextLong()));
        }

        return names;
    }
}
