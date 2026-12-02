/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics.collectors;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.strimzi.sova.config.SovaConfig;
import io.strimzi.sova.metrics.MetricSnapshot.PartitionMetrics;

/**
 * Collects topic partition topology and offset metadata via {@code AdminClient}.
 */
final class TopicCollector {
    private static final Logger LOGGER = LoggerFactory.getLogger(TopicCollector.class);

    private TopicCollector() {
    }

    /**
     * Holds all topic-level collected data.
     *
     * <p>Topology is always present for every partition described this cycle; offsets are not,
     * because a partition whose {@code listOffsets} call failed is dropped individually. Hence
     * the separate maps rather than one wider value.
     *
     * @param topicPartitionCounts partition counts per topic
     * @param partitions           topology per partition
     * @param latestOffsets        latest (high-water-mark) offset per partition
     * @param earliestOffsets      earliest available offset per partition
     */
    record TopicData(Map<String, Integer> topicPartitionCounts,
                     Map<TopicPartition, PartitionMetrics> partitions,
                     Map<TopicPartition, Long> latestOffsets,
                     Map<TopicPartition, Long> earliestOffsets) {
    }

    private record OffsetData(Map<TopicPartition, Long> latest, Map<TopicPartition, Long> earliest) {
    }

    /**
     * Lists, describes, and collects offset data for filtered topics, with one Admin client.
     *
     * @param admin  Kafka AdminClient
     * @param config application configuration, carrying the compiled topic filters
     * @return topic partition topology and offset data
     * @throws ExecutionException        on AdminClient error
     * @throws InterruptedException      on thread interrupt
     * @throws CollectionFailedException if no topic or offset lookup in the cycle succeeded
     */
    static TopicData collect(Admin admin, SovaConfig config)
        throws ExecutionException, InterruptedException, CollectionFailedException {
        return collect(List.of(admin), config);
    }

    /**
     * Lists, describes, and collects offset data for filtered topics, splitting the describe and
     * offset calls over the given Admin clients.
     *
     * <p>Describing topics is paged: the broker returns at most
     * {@code max.request.partition.size.limit} partitions (2000 by default) per response, and each
     * page is requested after the previous one arrives. With the topics split into one chunk per
     * client, the chunks are paged through in parallel. The offset lookups are split the same way,
     * by topic, so each client also looks up the leaders of its own topics only.
     *
     * @param admins Kafka AdminClients, at least one; the cheap single calls use the first
     * @param config application configuration, carrying the compiled topic filters
     * @return topic partition topology and offset data
     * @throws ExecutionException        on AdminClient error
     * @throws InterruptedException      on thread interrupt
     * @throws CollectionFailedException if no topic or offset lookup in the cycle succeeded
     */
    static TopicData collect(List<Admin> admins, SovaConfig config)
        throws ExecutionException, InterruptedException, CollectionFailedException {
        long startNs = System.nanoTime();
        Set<String> allTopics = admins.get(0).listTopics(new ListTopicsOptions().listInternal(true))
            .names()
            .get();
        List<String> filtered = new ArrayList<>();
        for (String topic : allTopics) {
            if (CollectorUtils.matches(topic, config.getTopicPattern(),
                config.getTopicExcludePattern())) {
                filtered.add(topic);
            }
        }
        LOGGER.debug("Topics: {} total, {} after filtering, listed in {} ms", allTopics.size(), filtered.size(),
            msSince(startNs));

        // Every chunk is dispatched before any is resolved, so the chunks run concurrently, each
        // on its own client. Per-topic futures rather than allTopicNames(): a topic deleted between
        // listTopics and describeTopics must cost us that topic, not the whole cycle. They are
        // resolved as one batch, so a chunk that only held deleted topics does not fail the cycle.
        long describeStartNs = System.nanoTime();
        List<List<String>> chunks = CollectorUtils.chunks(filtered, admins.size());
        Map<String, KafkaFuture<TopicDescription>> futures = new HashMap<>(filtered.size());
        for (int i = 0; i < chunks.size(); i++) {
            futures.putAll(admins.get(i).describeTopics(chunks.get(i)).topicNameValues());
        }
        Map<String, TopicDescription> descriptions = CollectorUtils.resolveAll(futures, "topic");
        LOGGER.debug("Described {} topics in {} chunk(s) in {} ms", descriptions.size(), chunks.size(),
            msSince(describeStartNs));
        return buildTopicData(admins, descriptions);
    }

    private static TopicData buildTopicData(List<Admin> admins, Map<String, TopicDescription> descriptions)
        throws InterruptedException, CollectionFailedException {
        Map<String, Integer> partitionCounts = new HashMap<>();
        Map<TopicPartition, PartitionMetrics> partitions = new HashMap<>();
        List<List<TopicPartition>> partitionsByTopic = new ArrayList<>(descriptions.size());

        for (Map.Entry<String, TopicDescription> entry : descriptions.entrySet()) {
            String topic = entry.getKey();
            List<TopicPartitionInfo> infos = entry.getValue()
                .partitions();
            partitionCounts.put(topic, infos.size());
            List<TopicPartition> topicPartitions = new ArrayList<>(infos.size());
            for (TopicPartitionInfo info : infos) {
                TopicPartition tp = new TopicPartition(topic, info.partition());
                partitions.put(tp, partitionMetrics(info));
                topicPartitions.add(tp);
            }
            partitionsByTopic.add(topicPartitions);
        }

        OffsetData offsets = collectOffsets(admins, partitionsByTopic, partitions.size());
        return new TopicData(partitionCounts, partitions, offsets.latest(), offsets.earliest());
    }

    static PartitionMetrics partitionMetrics(TopicPartitionInfo info) {
        int leaderId = info.leader() != null ? info.leader()
            .id() : -1;
        boolean preferred = !info.replicas()
            .isEmpty()
            && info.leader() != null
            && info.replicas()
            .get(0)
            .id() == info.leader()
            .id();
        boolean underReplicated = info.isr()
            .size() < info.replicas()
            .size();
        return new PartitionMetrics(leaderId, info.replicas()
            .size(), info.isr()
            .size(),
            preferred, underReplicated);
    }

    /**
     * Looks up the latest and earliest offsets, the topics split into one chunk per client.
     *
     * @param admins            Kafka AdminClients
     * @param partitionsByTopic the partitions to look up, grouped by topic
     * @param partitionCount    the number of partitions in total
     * @return the offsets, missing the partitions whose lookup failed
     * @throws InterruptedException      on thread interrupt
     * @throws CollectionFailedException if no partition's offset could be resolved
     */
    private static OffsetData collectOffsets(List<Admin> admins, List<List<TopicPartition>> partitionsByTopic,
                                             int partitionCount)
        throws InterruptedException, CollectionFailedException {
        long startNs = System.nanoTime();
        Map<TopicPartition, KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo>> latest = new HashMap<>(partitionCount);
        Map<TopicPartition, KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo>> earliest = new HashMap<>(partitionCount);
        List<List<List<TopicPartition>>> chunks = CollectorUtils.chunks(partitionsByTopic, admins.size());
        // Both lookups of every chunk are dispatched before any is resolved, so they overlap on the wire.
        for (int i = 0; i < chunks.size(); i++) {
            Map<TopicPartition, OffsetSpec> latestReq = new HashMap<>();
            Map<TopicPartition, OffsetSpec> earliestReq = new HashMap<>();
            for (List<TopicPartition> topicPartitions : chunks.get(i)) {
                for (TopicPartition tp : topicPartitions) {
                    latestReq.put(tp, OffsetSpec.latest());
                    earliestReq.put(tp, OffsetSpec.earliest());
                }
            }
            dispatch(admins.get(i), latestReq, latest);
            dispatch(admins.get(i), earliestReq, earliest);
        }

        OffsetData offsets = new OffsetData(resolveOffsets(latest, "latest offset for partition"),
            resolveOffsets(earliest, "earliest offset for partition"));
        LOGGER.debug("Listed the offsets of {} partitions in {} chunk(s) in {} ms", partitionCount, chunks.size(),
            msSince(startNs));
        return offsets;
    }

    /** Sends one {@code listOffsets} request and adds its per-partition futures to {@code futures}. */
    private static void dispatch(Admin admin, Map<TopicPartition, OffsetSpec> request,
                                 Map<TopicPartition, KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo>> futures) {
        ListOffsetsResult result = admin.listOffsets(request);
        for (TopicPartition tp : request.keySet()) {
            futures.put(tp, result.partitionResult(tp));
        }
    }

    /**
     * Resolves the {@code listOffsets} futures per partition, dropping the partitions that failed.
     *
     * @param futures the future per partition, from every chunk
     * @param kind    what failed, for the debug log
     * @return offset per partition, missing the ones that failed
     * @throws InterruptedException      on thread interrupt
     * @throws CollectionFailedException if no partition's offset could be resolved
     */
    private static Map<TopicPartition, Long> resolveOffsets(
            Map<TopicPartition, KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo>> futures, String kind)
        throws InterruptedException, CollectionFailedException {
        Map<TopicPartition, Long> offsets = new HashMap<>(futures.size());
        CollectorUtils.resolveAll(futures, kind)
            .forEach((tp, info) -> offsets.put(tp, info.offset()));
        return offsets;
    }

    private static long msSince(long startNs) {
        return (System.nanoTime() - startNs) / 1_000_000;
    }
}
