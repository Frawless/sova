/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics.collectors;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests for {@link CollectorUtils}. No Kafka broker needed.
 */
class CollectorUtilsTest {
    private static final Pattern ALL = Pattern.compile(".*");

    @Test
    void matchesRequiresTheWholeValueToBeIncludedAndNotExcluded() {
        Pattern include = Pattern.compile("my-.*");
        Optional<Pattern> excludeInternal = Optional.of(Pattern.compile("__.*"));

        assertTrue(CollectorUtils.matches("my-topic", include, Optional.empty()));
        assertFalse(CollectorUtils.matches("other", include, Optional.empty()),
                "the include pattern must match the whole value");
        assertFalse(CollectorUtils.matches("__consumer_offsets", ALL, excludeInternal),
                "exclude must win over include");
        assertTrue(CollectorUtils.matches("__consumer_offsets", ALL, Optional.empty()),
                "an absent exclude must exclude nothing");
    }

    @Test
    void chunksDealsItemsRoundRobinWithoutEmptyChunks() {
        assertEquals(List.of(List.of(1, 4, 7), List.of(2, 5), List.of(3, 6)),
                CollectorUtils.chunks(List.of(1, 2, 3, 4, 5, 6, 7), 3));
        assertEquals(List.of(List.of(1), List.of(2)), CollectorUtils.chunks(List.of(1, 2), 4),
                "fewer items than clients must not make empty chunks");
        assertEquals(List.of(List.of(1, 2, 3)), CollectorUtils.chunks(List.of(1, 2, 3), 1),
                "one client gets everything, as a single client did before the pool");
        assertEquals(List.of(), CollectorUtils.chunks(List.<Integer>of(), 3));
    }

    @Test
    void resolveAllKeepsSuccessesAndDropsFailures() throws Exception {
        KafkaFutureImpl<String> failed = new KafkaFutureImpl<>();
        failed.completeExceptionally(new UnknownTopicOrPartitionException("gone"));

        Map<String, KafkaFuture<String>> futures = new LinkedHashMap<>();
        futures.put("alive", KafkaFuture.completedFuture("value"));
        futures.put("deleted", failed);

        Map<String, String> resolved = CollectorUtils.resolveAll(futures, "topic");

        assertEquals(Map.of("alive", "value"), resolved,
                "a single failed element must not cost us the rest of the batch");
    }

    @Test
    void resolveAllThrowsWhenEveryElementOfTheBatchFailed() {
        KafkaFutureImpl<String> one = new KafkaFutureImpl<>();
        one.completeExceptionally(new TopicAuthorizationException("denied"));
        KafkaFutureImpl<String> two = new KafkaFutureImpl<>();
        two.completeExceptionally(new TopicAuthorizationException("denied"));

        Map<String, KafkaFuture<String>> futures = new LinkedHashMap<>();
        futures.put("a", one);
        futures.put("b", two);

        CollectionFailedException thrown = assertThrows(CollectionFailedException.class,
                () -> CollectorUtils.resolveAll(futures, "topic"),
                "a batch in which nothing resolved must not look like an empty cluster: returning "
                        + "an empty map would be published as a successful cycle, advancing the "
                        + "last-success timestamp and leaving no series at all");

        assertInstanceOf(TopicAuthorizationException.class, thrown.getCause(),
                "the underlying failure must survive so the log says why");
    }

    @Test
    void resolveAllReturnsEmptyForAnEmptyBatchWithoutThrowing() throws Exception {
        // A cluster that genuinely has no topics is not a failure, and must stay distinguishable
        // from one we were not allowed to ask about.
        assertTrue(CollectorUtils.resolveAll(Map.<String, KafkaFuture<String>>of(), "topic")
                .isEmpty());
    }
}
