/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics.collectors;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.function.Predicate;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListGroupsResult;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.strimzi.sova.config.SovaConfig;
import io.strimzi.sova.metrics.MetricSnapshot.ConsumerGroupStateKey;
import io.strimzi.sova.metrics.MetricSnapshot.ConsumerGroupTopicKey;
import io.strimzi.sova.metrics.MetricSnapshot.ConsumerGroupTopicPartitionKey;
import io.strimzi.sova.metrics.collectors.TopicCollector.TopicData;

/**
 * Collects consumer group membership, state, committed offsets, and lag via {@code AdminClient}.
 */
final class ConsumerGroupCollector {
    private static final Logger LOGGER = LoggerFactory.getLogger(ConsumerGroupCollector.class);

    /** Sentinel value emitted when a group has not committed to a partition of a consumed topic. */
    private static final long NO_COMMITTED_OFFSET = -1L;

    private ConsumerGroupCollector() { }

    /**
     * Holds all consumer-group-level collected data.
     *
     * <p>{@link #collect(Admin, SovaConfig)} fills only {@code members}, {@code states} and
     * {@code committedOffsets}, so that branch of a cycle needs no topic data and can run
     * concurrently with the topic branch.
     * {@link #computeLag(ConsumerGroupData, Predicate<String>, TopicData)} then fills the offset and lag
     * maps and drops {@code committedOffsets}.
     *
     * @param members           member counts per group
     * @param states            state presence map
     * @param committedOffsets  committed offsets per group, exactly as the broker reported them;
     *                          empty once lag has been computed
     * @param currentOffsets    committed offsets per group+topic+partition
     * @param currentOffsetSums sum of committed offsets per group+topic
     * @param lags              lag per group+topic+partition
     * @param lagSums           lag sum per group+topic
     */
    record ConsumerGroupData(Map<String, Integer> members,
            Map<ConsumerGroupStateKey, Boolean> states,
            Map<String, Map<TopicPartition, OffsetAndMetadata>> committedOffsets,
            Map<ConsumerGroupTopicPartitionKey, Long> currentOffsets,
            Map<ConsumerGroupTopicKey, Long> currentOffsetSums,
            Map<ConsumerGroupTopicPartitionKey, Long> lags,
            Map<ConsumerGroupTopicKey, Long> lagSums) { }

    /**
     * Rejects a group listing in which every broker failed.
     *
     * <p>{@code ListGroupsResult.valid()} never fails: when every broker errors it simply yields
     * no groups. Treating that as "the cluster has no groups" would publish a snapshot without any
     * consumer group series and advancing the last-success timestamp. Like every other lookup in a cycle, a
     * listing where nothing succeeded fails the cycle instead, so the previous snapshot keeps
     * being served.
     *
     * <p>{@code listGroups} asks each broker separately, so an empty listing with fewer errors
     * than brokers means some brokers answered and host no groups. That listing, a partial one,
     * and an empty one with no errors are all used as they are.
     *
     * @param valid       the groups the brokers did return
     * @param errors      the per-broker failures
     * @param brokerCount the number of brokers in the cluster
     * @throws CollectionFailedException if nothing was returned and every broker failed
     */
    static void requireUsableListing(Collection<GroupListing> valid, Collection<Throwable> errors,
                                     int brokerCount) throws CollectionFailedException {
        if (valid.isEmpty() && !errors.isEmpty() && errors.size() >= brokerCount) {
            throw new CollectionFailedException("Listing consumer groups failed: " + errors.size()
                    + " error(s) from " + brokerCount + " broker(s) and no groups returned",
                    errors.iterator().next());
        }
    }

    /**
     * Lists consumer groups and filters them by the configured include/exclude patterns.
     *
     * @param admin  Kafka AdminClient
     * @param config application configuration, carrying the compiled group filters
     * @return filtered list of group IDs
     * @throws ExecutionException   on AdminClient error
     * @throws InterruptedException on thread interrupt
     * @throws CollectionFailedException if listing failed on every broker
     */
    private static List<String> listGroupIds(Admin admin, SovaConfig config)
            throws ExecutionException, InterruptedException, CollectionFailedException {
        // valid() rather than all(): all() completes exceptionally if any single broker could not
        // be queried, so one slow or unreachable broker in a cluster of three would abort this
        // branch and cost the whole cycle, while two thirds of the groups were right there. The
        // per-element handling below exists for exactly that reason; this call was the last one
        // still failing wholesale.
        ListGroupsResult result = admin.listGroups(ListGroupsOptions.forConsumerGroups());
        Collection<GroupListing> allGroups = result.valid().get();
        Collection<Throwable> errors = result.errors().get();
        if (allGroups.isEmpty() && !errors.isEmpty()) {
            // Only on this rare path is the broker count needed, to tell "nobody answered" from
            // "the brokers that answered host no groups".
            requireUsableListing(allGroups, errors, admin.describeCluster().nodes().get().size());
        }
        if (!errors.isEmpty()) {
            LOGGER.warn("Listing consumer groups failed on {} broker(s); groups they host are missing "
                    + "from this cycle. First failure: {}", errors.size(),
                    errors.iterator().next().toString());
        }
        List<String> groupIds = new ArrayList<>();
        for (GroupListing listing : allGroups) {
            if (CollectorUtils.matches(listing.groupId(), config.getGroupPattern(),
                    config.getGroupExcludePattern())) {
                groupIds.add(listing.groupId());
            }
        }
        LOGGER.debug("Consumer groups: {} total, {} after filtering", allGroups.size(), groupIds.size());
        return groupIds;
    }

    /**
     * Lists, describes, and fetches committed offsets for the filtered consumer groups, with one
     * Admin client.
     *
     * @param admin  Kafka AdminClient
     * @param config application configuration
     * @return group membership, state, and committed offsets
     * @throws ExecutionException   on AdminClient error
     * @throws InterruptedException on thread interrupt
     * @throws CollectionFailedException if listing groups failed on every broker, or if no group
     *                                   description or offset lookup succeeded
     */
    static ConsumerGroupData collect(Admin admin, SovaConfig config)
            throws ExecutionException, InterruptedException,
            CollectionFailedException {
        return collect(List.of(admin), config);
    }

    /**
     * Lists, describes, and fetches committed offsets for the filtered consumer groups, splitting
     * the describe and offset calls over the given Admin clients.
     *
     * <p>The Admin client already batches both calls per group coordinator, but sends one
     * request at a time per broker, so a coordinator's describe and offset fetch for all of its
     * groups run one after the other and its whole OffsetFetch response is parsed on one client
     * thread. With the groups split into one chunk per client, the chunks run in parallel.
     *
     * @param admins Kafka AdminClients, at least one; the listing uses the first
     * @param config application configuration
     * @return group membership, state, and committed offsets
     * @throws ExecutionException   on AdminClient error
     * @throws InterruptedException on thread interrupt
     * @throws CollectionFailedException if listing groups failed on every broker, or if no group
     *                                   description or offset lookup succeeded
     */
    static ConsumerGroupData collect(List<Admin> admins, SovaConfig config)
            throws ExecutionException, InterruptedException,
            CollectionFailedException {
        long startNs = System.nanoTime();
        List<String> groupIds = listGroupIds(admins.get(0), config);
        LOGGER.debug("Listed consumer groups in {} ms", msSince(startNs));
        Map<String, Integer> members = new HashMap<>();
        Map<ConsumerGroupStateKey, Boolean> states = new HashMap<>();

        if (groupIds.isEmpty()) {
            return withCommitted(members, states, Map.of());
        }

        // Every request is dispatched before any is resolved: the descriptions and the committed
        // offsets do not depend on each other, and each chunk runs on its own client. Per-group
        // futures rather than all(): a group deleted between listGroups and these calls must cost
        // us that group, not the whole cycle. They are resolved as one batch per kind, so a chunk
        // that only held deleted groups does not fail the cycle.
        long fetchStartNs = System.nanoTime();
        List<List<String>> chunks = CollectorUtils.chunks(groupIds, admins.size());
        Map<String, KafkaFuture<ConsumerGroupDescription>> describeFutures = new HashMap<>(groupIds.size());
        Map<String, KafkaFuture<Map<TopicPartition, OffsetAndMetadata>>> offsetFutures =
                new HashMap<>(groupIds.size());
        for (int i = 0; i < chunks.size(); i++) {
            Admin admin = admins.get(i);
            List<String> chunk = chunks.get(i);
            describeFutures.putAll(admin.describeConsumerGroups(chunk).describedGroups());

            Map<String, ListConsumerGroupOffsetsSpec> req = new HashMap<>();
            for (String gid : chunk) {
                req.put(gid, new ListConsumerGroupOffsetsSpec());
            }
            ListConsumerGroupOffsetsResult result = admin.listConsumerGroupOffsets(req);
            for (String gid : chunk) {
                offsetFutures.put(gid, result.partitionsToOffsetAndMetadata(gid));
            }
        }

        Map<String, ConsumerGroupDescription> descriptions =
                CollectorUtils.resolveAll(describeFutures, "consumer group");
        for (Map.Entry<String, ConsumerGroupDescription> e : descriptions.entrySet()) {
            members.put(e.getKey(), e.getValue().members().size());
            states.put(new ConsumerGroupStateKey(
                    e.getKey(), e.getValue().groupState().toString()), true);
        }

        ConsumerGroupData data = withCommitted(members, states,
                CollectorUtils.resolveAll(offsetFutures, "committed offsets for group"));
        LOGGER.debug("Described and fetched the offsets of {} groups in {} chunk(s) in {} ms", groupIds.size(),
                chunks.size(), msSince(fetchStartNs));
        return data;
    }

    private static long msSince(long startNs) {
        return (System.nanoTime() - startNs) / 1_000_000;
    }

    private static ConsumerGroupData withCommitted(Map<String, Integer> members,
            Map<ConsumerGroupStateKey, Boolean> states,
            Map<String, Map<TopicPartition, OffsetAndMetadata>> committedOffsets) {
        return new ConsumerGroupData(members, states, committedOffsets,
                Map.of(), Map.of(), Map.of(), Map.of());
    }

    /**
     * Computes lag from committed offsets and the topic high-water marks. Pure arithmetic — no
     * AdminClient calls — which is why it can wait until both branches of the cycle are in.
     *
     * <p>Takes a topic filter rather than the whole {@link SovaConfig}: deciding whether a topic
     * is reported is all the arithmetic needs from it, and a narrower parameter is one a test can
     * supply without a back door into the config object.
     *
     * @param groups      what {@link #collect(Admin, SovaConfig)} returned
     * @param topicFilter {@code true} for topics that should be reported
     * @param topicData   topic data from the same cycle, used for high-water marks
     * @return assembled consumer group data
     */
    static ConsumerGroupData computeLag(ConsumerGroupData groups, Predicate<String> topicFilter, TopicData topicData) {
        Map<ConsumerGroupTopicPartitionKey, Long> currentOffsets = new HashMap<>();
        Map<ConsumerGroupTopicKey, Long> currentOffsetSums = new HashMap<>();
        Map<ConsumerGroupTopicPartitionKey, Long> lags = new HashMap<>();
        Map<ConsumerGroupTopicKey, Long> lagSums = new HashMap<>();

        for (Map.Entry<String, Map<TopicPartition, OffsetAndMetadata>> g : groups.committedOffsets().entrySet()) {
            collectGroup(g.getKey(), g.getValue(), topicFilter, topicData,
                    currentOffsets, currentOffsetSums, lags, lagSums);
        }
        return new ConsumerGroupData(groups.members(), groups.states(), Map.of(),
                currentOffsets, currentOffsetSums, lags, lagSums);
    }

    /**
     * Accumulates one group's committed offsets and lag into the shared maps.
     *
     * <p>Offsets are grouped by topic first, then every partition of each such topic is walked,
     * not just the committed ones. A topic only appears in the committed map if the group has at
     * least one real commit on it, so a topic the group has never committed to produces no series.
     * Within such a topic, a series is emitted for every partition, carrying {@code -1} where the
     * group has not committed. The broker does not tell us about those gaps, because a spec with
     * no partition list returns only committed partitions, so we reconstruct them from the
     * partition count {@link TopicCollector} already collected, with no extra AdminClient round
     * trip.
     */
    private static void collectGroup(String gid,
            Map<TopicPartition, OffsetAndMetadata> offsets, Predicate<String> topicFilter,
            TopicData topicData,
            Map<ConsumerGroupTopicPartitionKey, Long> currentOffsets,
            Map<ConsumerGroupTopicKey, Long> currentOffsetSums,
            Map<ConsumerGroupTopicPartitionKey, Long> lags,
            Map<ConsumerGroupTopicKey, Long> lagSums) {

        Map<String, Map<Integer, Long>> committedByTopic = new HashMap<>();
        for (Map.Entry<TopicPartition, OffsetAndMetadata> e : offsets.entrySet()) {
            String topic = e.getKey().topic();
            // A null value means the group has no committed offset for this partition. With our
            // spec that should not occur, but the admin client can produce it, so skip it rather
            // than record a phantom commit.
            if (e.getValue() == null) {
                LOGGER.debug("Skipping null OffsetAndMetadata for group '{}' topic '{}' partition {}",
                        gid, topic, e.getKey().partition());
                continue;
            }
            if (topicFilter.test(topic)) {
                committedByTopic.computeIfAbsent(topic, t -> new HashMap<>())
                        .put(e.getKey().partition(), e.getValue().offset());
            }
        }

        for (Map.Entry<String, Map<Integer, Long>> tEntry : committedByTopic.entrySet()) {
            String topic = tEntry.getKey();
            Map<Integer, Long> committed = tEntry.getValue();
            Integer partitionCount = topicData.topicPartitionCounts().get(topic);
            if (partitionCount == null) {
                // The group commits to a topic we did not collect this cycle (e.g. deleted between
                // listTopics and describeTopics), so we have no partition count and no high-water
                // marks. Nothing useful to emit.
                LOGGER.debug("Skipping group '{}' topic '{}': no partition count in this cycle's "
                        + "topic data (topic may have been deleted mid-cycle)", gid, topic);
                continue;
            }

            ConsumerGroupTopicKey cgTKey = new ConsumerGroupTopicKey(gid, topic);
            for (int partition = 0; partition < partitionCount; partition++) {
                ConsumerGroupTopicPartitionKey cgTpKey = new ConsumerGroupTopicPartitionKey(
                        gid, topic, String.valueOf(partition));
                Long committedOff = committed.get(partition);

                if (committedOff == null) {
                    currentOffsets.put(cgTpKey, NO_COMMITTED_OFFSET);
                    lags.put(cgTpKey, NO_COMMITTED_OFFSET);

                    continue;
                }

                currentOffsets.put(cgTpKey, committedOff);
                currentOffsetSums.merge(cgTKey, committedOff, Long::sum);

                Long latest = topicData.latestOffsets().get(new TopicPartition(topic, partition));
                if (latest == null) {
                    // No high-water mark this cycle, so no lag can be computed.
                    continue;
                }
                // Negative lag is reported as it comes out, never clamped to zero: a committed
                // offset ahead of the high-water mark is a real anomaly, and rounding it away
                // only hides it. One caveat — the high-water mark and the committed offset are
                // read by two branches running concurrently, so they are never quite of the same
                // instant and a busy partition can briefly show a small negative that means
                // nothing. Alert on sustained negatives, not on a single sample.
                long lag = latest - committedOff;
                lags.put(cgTpKey, lag);
                lagSums.merge(cgTKey, lag, Long::sum);
            }
        }
    }
}
