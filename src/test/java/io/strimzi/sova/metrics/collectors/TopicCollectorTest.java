/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics.collectors;

import java.lang.reflect.Proxy;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import io.strimzi.sova.config.SovaConfig;
import io.strimzi.sova.metrics.MetricSnapshot.PartitionMetrics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for how {@link TopicCollector} turns a described partition into its metrics.
 *
 * <p>A single-broker integration cluster can only ever produce the healthy case: the leader is
 * always set and always the first replica, and the ISR always equals the replica set. The cases
 * that drive alerts need a described partition built by hand.
 */
@SuppressWarnings("checkstyle:ClassDataAbstractionCoupling")
class TopicCollectorTest {
    private static final Node N0 = new Node(0, "b0", 9092);
    private static final Node N1 = new Node(1, "b1", 9092);
    private static final Node N2 = new Node(2, "b2", 9092);

    static Stream<Arguments> partitions() {
        return Stream.of(
                Arguments.of("healthy: preferred leader and full ISR",
                        new TopicPartitionInfo(0, N0, List.of(N0, N1, N2), List.of(N0, N1, N2)),
                        new PartitionMetrics(0, 3, 3, true, false)),
                Arguments.of("no leader reports -1 and cannot be the preferred leader",
                        new TopicPartitionInfo(0, null, List.of(N0, N1, N2), List.of(N1, N2)),
                        new PartitionMetrics(-1, 3, 2, false, true)),
                Arguments.of("leader that is not the first replica is not preferred",
                        new TopicPartitionInfo(0, N1, List.of(N0, N1, N2), List.of(N0, N1, N2)),
                        new PartitionMetrics(1, 3, 3, false, false)),
                Arguments.of("ISR smaller than the replica set is under-replicated",
                        new TopicPartitionInfo(0, N0, List.of(N0, N1, N2), List.of(N0, N1)),
                        new PartitionMetrics(0, 3, 2, true, true)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("partitions")
    void partitionMetricsAreDerivedFromTheDescribedPartition(
            String scenario, TopicPartitionInfo info, PartitionMetrics expected) {
        assertEquals(expected, TopicCollector.partitionMetrics(info), scenario);
    }

    @Test
    void listsInternalTopics() {
        AtomicReference<ListTopicsOptions> captured = new AtomicReference<>();
        Admin admin = (Admin) Proxy.newProxyInstance(
                Admin.class.getClassLoader(), new Class<?>[] {Admin.class},
                (proxy, method, args) -> {
                    if ("listTopics".equals(method.getName()) && args != null && args.length == 1) {
                        captured.set((ListTopicsOptions) args[0]);
                    }
                    throw new IllegalStateException("stop after listTopics");
                });

        assertThrows(IllegalStateException.class,
                () -> TopicCollector.collect(List.of(admin), SovaConfig.forTesting("localhost:9092")));

        assertNotNull(captured.get(), "listTopics must be called with options");
        assertTrue(captured.get().shouldListInternal(), "internal topics must be listed");
    }

    /**
     * With two clients, each describes and looks up the offsets of its own chunk of topics. The
     * chunk whose only topic was deleted after the listing fails entirely, which must cost that
     * topic and not the cycle: the futures of all chunks are resolved as one batch.
     */
    @Test
    void poolSplitsTopicsOverClientsAndADeletedTopicCostsOnlyItself() throws Exception {
        Admin first = pooledAdmin();
        Admin second = pooledAdmin();
        ListTopicsResult listing = mock(ListTopicsResult.class);
        when(listing.names()).thenReturn(KafkaFuture.completedFuture(Set.of("alive", "deleted")));
        when(first.listTopics(any(ListTopicsOptions.class))).thenReturn(listing);

        TopicCollector.TopicData data = TopicCollector.collect(List.of(first, second),
                SovaConfig.forTesting("localhost:9092"));

        TopicPartition alive = new TopicPartition("alive", 0);
        assertEquals(Map.of("alive", 1), data.topicPartitionCounts());
        assertEquals(Map.of(alive, 42L), data.latestOffsets());
        assertEquals(Map.of(alive, 42L), data.earliestOffsets());
        verify(second, never()).listTopics(any(ListTopicsOptions.class));
        // One topic per client: each described exactly its own chunk
        verify(first).describeTopics(anyCollection());
        verify(second).describeTopics(anyCollection());
    }

    /**
     * A mocked client that describes "alive" as one partition, fails "deleted" as deleted, and
     * answers every offset lookup with 42.
     */
    @SuppressWarnings("unchecked")
    private static Admin pooledAdmin() {
        Admin admin = mock(Admin.class);

        when(admin.describeTopics(anyCollection())).thenAnswer(invocation -> {
            Map<String, KafkaFuture<TopicDescription>> futures = new HashMap<>();
            for (String topic : (Collection<String>) invocation.getArgument(0)) {
                if ("deleted".equals(topic)) {
                    KafkaFutureImpl<TopicDescription> failed = new KafkaFutureImpl<>();
                    failed.completeExceptionally(new UnknownTopicOrPartitionException(topic));
                    futures.put(topic, failed);
                } else {
                    futures.put(topic, KafkaFuture.completedFuture(new TopicDescription(topic, false,
                            List.of(new TopicPartitionInfo(0, N0, List.of(N0), List.of(N0))))));
                }
            }
            DescribeTopicsResult result = mock(DescribeTopicsResult.class);
            when(result.topicNameValues()).thenReturn(futures);
            return result;
        });

        when(admin.listOffsets(anyMap())).thenAnswer(invocation -> {
            Map<TopicPartition, KafkaFuture<ListOffsetsResultInfo>> futures = new HashMap<>();
            for (TopicPartition tp : ((Map<TopicPartition, OffsetSpec>) invocation.getArgument(0)).keySet()) {
                futures.put(tp, KafkaFuture.completedFuture(new ListOffsetsResultInfo(42L, -1L, Optional.empty())));
            }
            return new ListOffsetsResult(futures);
        });

        return admin;
    }
}
