/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.perf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.AfterParameterizedClassInvocation;
import org.junit.jupiter.params.BeforeParameterizedClassInvocation;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.github.dockerjava.api.model.Ulimit;

import io.strimzi.sova.config.SovaConfig;
import io.strimzi.sova.metrics.MetricsRegistry;
import io.strimzi.sova.metrics.TestSnapshots;
import io.strimzi.sova.metrics.collectors.MetricsCollector;
import io.strimzi.sova.perf.utils.PerfRecorder;
import io.strimzi.test.container.StrimziKafkaCluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Measures how long a collection cycle takes, and how large a scrape gets, on clusters with many
 * topics, partitions and consumer groups. Each {@link Scenario} from {@link #scenarios()} is one
 * cluster, created before its tests run and deleted after them, and its average cycle must stay
 * within the scenario's expected time multiplied by {@link #CYCLE_BUFFER}.
 *
 * <p>Skipped unless {@code -Dsova.perf=true} is set: creating a large cluster takes minutes, so
 * this is a tool to run by hand, not part of the {@code -Pfailsafe} build:
 *
 * <pre>
 * mvn verify -Pfailsafe -Dskip.surefire=true -Dit.test=CollectionPerfIT -Dsova.perf=true
 * </pre>
 *
 * <p>{@code -Dsova.perf.scenario=<text>} runs only the scenarios whose name contains the text,
 * for example {@code -Dsova.perf.scenario="100000 groups"}.
 *
 * <p>The groups have committed offsets but no members, which costs the collector the same
 * requests as live groups. The broker runs in one container on the same host, so there is no
 * network latency: on a real cluster each sequential request adds a round trip.
 *
 * <p>More than about 30,000 partitions need a higher {@code vm.max_map_count} on the container
 * host (the Podman or Docker VM), because the broker memory-maps two index files per partition,
 * for example {@code podman machine ssh sudo sysctl -w vm.max_map_count=1000000}.
 */
@EnabledIfSystemProperty(named = "sova.perf", matches = "true")
@ParameterizedClass(name = "{0}")
@MethodSource("scenarios")
@SuppressWarnings({"checkstyle:ClassDataAbstractionCoupling", "checkstyle:ClassFanOutComplexity"})
class CollectionPerfIT {
    private static final Logger LOGGER = LoggerFactory.getLogger(CollectionPerfIT.class);

    /** Cycles measured per cluster; the first includes JIT warm-up and is not judged. */
    private static final int CYCLES = 10;
    /** Sizes are logged in megabytes, as decimal multiples of a byte. */
    private static final long BYTES_PER_MB = 1_000_000L;
    /**
     * Headroom over a scenario's expected cycle time, for slower machines and noise.
     */
    private static final double CYCLE_BUFFER = 2.0;
    /** No cycle may take longer than the default collection interval, whatever the scenario. */
    private static final long MAX_CYCLE_MS = 30_000L;

    private static final String TOPIC_PREFIX = "perf-topic-";
    private static final String GROUP_PREFIX = "perf-group-";
    private static final int TOPIC_BATCH = 500;
    /**
     * The KRaft controller rejects a CreateTopics request of more than about 10,000 partitions with
     * PolicyViolationException ("Excessively large number of partitions per request").
     */
    private static final int MAX_PARTITIONS_PER_CREATE = 5_000;
    /**
     * Groups committed at once. The Admin client sends the requests one after another, so on a slow
     * broker a large batch runs into the API timeout before its last requests are even sent.
     */
    private static final int GROUP_BATCH = 200;
    /** The broker's limit of open files, well above one per partition of the largest scenario. */
    private static final long BROKER_OPEN_FILES = 1_048_576L;
    /** Where the test container's broker keeps its logs, its log.dirs. */
    private static final String BROKER_LOG_DIR = "/tmp/default-log-dir";
    /** How long populating a cluster may take, so a stuck setup fails the scenario rather than the CI job. */
    private static final long POPULATE_TIMEOUT_MS = 15 * 60_000L;
    /** Timeout of the commit that checks whether the group coordinator is ready. */
    private static final int COORDINATOR_PROBE_TIMEOUT_MS = 10_000;
    /** The end of a broker log kept when a scenario fails; the whole log of a large cluster is huge. */
    private static final int BROKER_LOG_TAIL_CHARS = 20_000_000;

    private static StrimziKafkaCluster kafka;
    private static Admin admin;

    /**
     * One cluster to measure.
     *
     * @param topics          number of topics
     * @param partitions      partitions per topic
     * @param groups          number of consumer groups
     * @param topicsPerGroup  topics each group commits offsets on, every partition
     * @param kafkaHeap       broker heap, as in {@code -Xmx}
     * @param expectedCycleMs expected average cycle time after the first, before {@link #CYCLE_BUFFER}
     */
    record Scenario(int topics, int partitions, int groups, int topicsPerGroup, String kafkaHeap, long expectedCycleMs) {
        long lagSeries() {
            return (long) groups * topicsPerGroup * partitions;
        }

        @Override
        public String toString() {
            return topics + " topics x " + partitions + " partitions, " + groups + " groups x " + topicsPerGroup + " topics";
        }
    }

    static List<Scenario> scenarios() {
        String only = System.getProperty("sova.perf.scenario", "");
        return Stream.of(
            // Each scenario varies one thing against the reference. Expected times are the measured
            // averages with a single Admin client, rounded up; the issue #38 ones are estimates.
            // Small baseline: a quick check that the test and the cluster work
            new Scenario(1_000, 10, 1_000, 5, "2g", 350),
            // 100k partitions in 10k topics, 500k lag series: the reference
            new Scenario(10_000, 10, 10_000, 5, "6g", 8_500),
            // The same 100k partitions in 5x the topics: what the topic count costs
            new Scenario(50_000, 2, 10_000, 5, "6g", 4_000),
            // Few topics, 100k groups each on 2 topics: what the group count costs
            new Scenario(1_000, 10, 100_000, 2, "4g", 6_000),
            // Few wide topics, as in https://github.com/strimzi/sova/issues/38: 700 partitions per
            // topic, each group on 2 topics, so 1,400 lag series per group; 840k lag series
            new Scenario(120, 700, 600, 2, "6g", 10_000),
            // The same shape at the size of the issue: 168k partitions, 2.5M lag series
            new Scenario(240, 700, 1_800, 2, "6g", 20_000)
        ).filter(s -> s.toString().contains(only)).toList();
    }

    @Parameter
    Scenario scenario;

    @BeforeParameterizedClassInvocation
    static void createCluster(Scenario scenario) throws Exception {
        LOGGER.info("=== Scenario: {} ({} partitions, {} lag series, broker heap {}) ===",
                scenario, scenario.topics() * scenario.partitions(), scenario.lagSeries(), scenario.kafkaHeap());
        long start = System.nanoTime();
        kafka = new StrimziKafkaCluster.StrimziKafkaClusterBuilder()
                .withNumberOfBrokers(1)
                .withSharedNetwork()
                .withAdditionalKafkaConfiguration(Map.of(
                        // Index files are preallocated at this size (10 MB by default) for every
                        // partition; empty partitions do not need it.
                        "log.index.size.max.bytes", "65536"))
                .withContainerCustomizer(c -> c
                    .withEnv("KAFKA_HEAP_OPTS", "-Xms" + scenario.kafkaHeap() + " -Xmx" + scenario.kafkaHeap())
                    // The broker creates the log of every partition one after another, before it creates
                    // __consumer_offsets; on the disk of a CI machine that took over 12 minutes for 168k
                    // partitions. In memory it is fast everywhere, and the partitions are empty: the
                    // preallocated index files are sparse.
                    .withTmpFs(Map.of(BROKER_LOG_DIR, "rw"))
                    // At most 2 CPUs: the same as docker run --cpus=2 (NanoCpus is CPUs x 10^9). The broker
                    // keeps a file open for every partition, and the Docker default of a CI machine, 65536
                    // open files, is fewer than the largest scenarios have partitions: the broker then fails
                    // to create the rest, and stops once it cannot write its own metadata log.
                    .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig()
                        .withNanoCPUs(2_000_000_000L)
                        .withUlimits(List.of(new Ulimit("nofile", BROKER_OPEN_FILES, BROKER_OPEN_FILES)))))
                .build();
        kafka.start();
        LOGGER.info("Kafka started in {} ms at {}", msSince(start), kafka.getBootstrapServers());

        admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));

        try {
            populate(scenario);
        } catch (Exception | AssertionError e) {
            saveBrokerLog(scenario);
            throw e;
        }
    }

    private static void populate(Scenario scenario) throws ExecutionException, InterruptedException {
        long start = System.nanoTime();
        long deadlineNs = start + TimeUnit.MILLISECONDS.toNanos(POPULATE_TIMEOUT_MS);
        createTopics(scenario.topics(), scenario.partitions());
        LOGGER.info("Created {} topics with {} partitions each in {} ms", scenario.topics(), scenario.partitions(), msSince(start));

        start = System.nanoTime();
        awaitGroupCoordinator(groupOffsets(0, scenario.topics(), scenario.partitions(), scenario.topicsPerGroup()), deadlineNs);
        LOGGER.info("Group coordinator ready after {} ms", msSince(start));

        start = System.nanoTime();
        commitGroupOffsets(scenario.topics(), scenario.partitions(), scenario.groups(), scenario.topicsPerGroup(), deadlineNs);
        LOGGER.info("Committed offsets for {} groups on {} topics each in {} ms",
                scenario.groups(), scenario.topicsPerGroup(), msSince(start));
    }

    @AfterParameterizedClassInvocation
    static void deleteCluster() {
        if (admin != null) {
            admin.close();
            admin = null;
        }
        if (kafka != null) {
            kafka.stop();
            kafka = null;
        }
    }

    @Test
    void cycleAndScrapeOnLargeCluster() throws Exception {
        try {
            measure();
        } catch (Exception | AssertionError e) {
            saveBrokerLog(scenario);
            throw e;
        }
    }

    private void measure() throws Exception {
        // Sova runs in this JVM, not in a container: these are its CPUs and heap
        LOGGER.info("Sova (the test JVM): {} CPUs, max heap {} MB",
                Runtime.getRuntime().availableProcessors(), Runtime.getRuntime().maxMemory() / BYTES_PER_MB);
        // -Dsova.perf.adminPoolSize=1 measures a single Admin client, as before the pool
        int adminPoolSize = Integer.getInteger("sova.perf.adminPoolSize", 4);
        LOGGER.info("Sova Admin client pool: {} client(s)", adminPoolSize);

        MetricsRegistry registry = new MetricsRegistry();
        SovaConfig config = SovaConfig.forTesting(kafka.getBootstrapServers());
        // Separate clients from the one that populated the cluster, as KafkaAdminClient.createPool makes them
        List<Admin> sovaAdmins = new ArrayList<>(adminPoolSize);
        for (int adminIndex = 0; adminIndex < adminPoolSize; adminIndex++) {
            sovaAdmins.add(Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers())));
        }
        // Profiles the cycles, Sova and the broker, into target/sova-perf/<time>-<scenario>-pool<N>;
        // -Dsova.perf.profile=false runs without it, -Dsova.perf.outputDir puts it elsewhere
        boolean profile = !"false".equalsIgnoreCase(System.getProperty("sova.perf.profile"));
        LOGGER.info("Profiling: {}", profile);
        PerfRecorder recorder = profile
                ? PerfRecorder.start(Path.of(System.getProperty("sova.perf.outputDir", "target/sova-perf")),
                    scenario + " pool" + adminPoolSize, new ArrayList<>(kafka.getNodes()),
                    Map.of("scenario", scenario, "adminPoolSize", adminPoolSize, "cycles", CYCLES))
                : null;
        List<Long> cycleMs = new ArrayList<>();

        try {
            MetricsCollector collector = new MetricsCollector(sovaAdmins, registry, config);
            for (int cycleIndex = 0; cycleIndex < CYCLES; cycleIndex++) {
                long startEpochMs = System.currentTimeMillis();
                long previousCollectedAtMs = registry.lastCollectedAtMs();
                long start = System.nanoTime();
                // As the scheduler runs it: a failed cycle is logged and leaves the snapshot as it was
                collector.collect();
                cycleMs.add(msSince(start));
                assertTrue(registry.lastCollectedAtMs() != previousCollectedAtMs,
                        "Cycle " + (cycleIndex + 1) + " published no snapshot, see the log for why");
                LOGGER.info("Cycle {}/{}: {} ms{}", cycleIndex + 1, CYCLES, cycleMs.get(cycleIndex), cycleIndex == 0 ? " (warm-up, not judged)" : "");
                if (recorder != null) {
                    recorder.cycle(cycleIndex, startEpochMs, System.currentTimeMillis(), sovaAdmins);
                }
            }
        } finally {
            // Before the scrape below, so the profile holds the cycles only
            if (recorder != null) {
                recorder.close();
            }
            sovaAdmins.forEach(Admin::close);
        }

        long scrapeStart = System.nanoTime();
        String scraped = TestSnapshots.scrape(registry);
        long scrapeMs = msSince(scrapeStart);
        // Counted without collecting the lines: with 200k groups the scrape is about a gigabyte.
        long kafkaSeries = scraped.lines().filter(line -> line.startsWith("kafka_")).count();
        long lagSeries = scraped.lines().filter(line -> line.startsWith("kafka_consumergroup_lag{") && line.contains(GROUP_PREFIX)).count();

        // With pre-rendering the text is rendered and compressed once per cycle, and a scrape only
        // copies the prepared bytes and renders the few process families
        long renderStart = System.nanoTime();
        long renderedBytes = registry.renderCurrent().deflate().length;
        long renderMs = msSince(renderStart);

        // The first cycle includes JIT warm-up and client metadata bootstrap, so it is not judged.
        List<Long> steady = cycleMs.subList(1, cycleMs.size());
        long averageMs = (long) steady.stream().mapToLong(Long::longValue).average().orElseThrow();
        long slowestMs = steady.stream().mapToLong(Long::longValue).max().orElseThrow();
        long limitMs = (long) (scenario.expectedCycleMs() * CYCLE_BUFFER);

        LOGGER.info("""
                === Result: {}, {} Admin client(s), profiling {} ===
                  cycles:  {} ms
                  average: {} ms (expected {} ms, limit {} ms with buffer x{})
                  slowest: {} ms (limit {} ms, the collection interval)
                  scrape:  {} ms, {} MB, {} kafka series, {} of them lag (rendered per scrape, uncompressed)
                  pre-rendered: {} ms once per cycle, {} MB compressed""",
                scenario, adminPoolSize, profile, cycleMs, averageMs, scenario.expectedCycleMs(), limitMs, CYCLE_BUFFER,
                slowestMs, MAX_CYCLE_MS, scrapeMs, scraped.length() / BYTES_PER_MB, kafkaSeries, lagSeries,
                renderMs, renderedBytes / BYTES_PER_MB);
        // Before the assertions, so that a scenario over its limit is in the job summary too
        appendSummaryRow(String.format(Locale.ROOT, "| %s | %d | %,d ms | %,d ms | %,d ms | %,d ms | %,d ms | %,d MB | %,d ms, %,d MB |",
                scenario, adminPoolSize, averageMs, scenario.expectedCycleMs(), limitMs, slowestMs, renderMs,
                renderedBytes / BYTES_PER_MB, scrapeMs, scraped.length() / BYTES_PER_MB));

        // Every partition and every group made it into the snapshot, so the timing covers all of them.
        assertEquals((long) scenario.topics() * scenario.partitions(), scraped.lines()
                .filter(line -> line.startsWith("kafka_topic_partition_current_offset{") && line.contains(TOPIC_PREFIX))
                .count());
        assertEquals(scenario.groups(), scraped.lines()
                .filter(line -> line.startsWith("kafka_consumergroup_members{") && line.contains(GROUP_PREFIX))
                .count());
        assertEquals(scenario.lagSeries(), lagSeries);

        assertTrue(averageMs <= limitMs, "Average cycle took " + averageMs + " ms, expected " + scenario.expectedCycleMs()
                + " ms, limit with buffer " + limitMs + " ms");
        assertTrue(slowestMs <= MAX_CYCLE_MS, "Slowest cycle took " + slowestMs + " ms, longer than the "
                + MAX_CYCLE_MS + " ms collection interval");
    }

    private static void createTopics(int topicsCount, int partitions) throws ExecutionException, InterruptedException {
        // Bounded by partitions too, see MAX_PARTITIONS_PER_CREATE
        int batchSize = Math.max(1, Math.min(TOPIC_BATCH, MAX_PARTITIONS_PER_CREATE / partitions));

        for (int from = 0; from < topicsCount; from += batchSize) {
            List<NewTopic> batch = new ArrayList<>();
            for (int topic = from; topic < Math.min(from + batchSize, topicsCount); topic++) {
                batch.add(new NewTopic(TOPIC_PREFIX + topic, partitions, (short) 1));
            }
            admin.createTopics(batch).all().get();
        }
    }

    /**
     * Commits the first group's offsets until it succeeds. The broker applies metadata in order, so
     * {@code __consumer_offsets}, created by the first commit, waits behind every partition log the
     * topics need; with 100k partitions on a slow disk that takes minutes, and until then every
     * commit only times out.
     */
    private static void awaitGroupCoordinator(Map<TopicPartition, OffsetAndMetadata> offsets, long deadlineNs)
            throws InterruptedException {
        AlterConsumerGroupOffsetsOptions options = new AlterConsumerGroupOffsetsOptions().timeoutMs(COORDINATOR_PROBE_TIMEOUT_MS);
        while (true) {
            try {
                admin.alterConsumerGroupOffsets(GROUP_PREFIX + 0, offsets, options).all().get();
                return;
            } catch (ExecutionException e) {
                assertTrue(System.nanoTime() < deadlineNs, "The group coordinator was not ready within "
                        + POPULATE_TIMEOUT_MS + " ms of the start of the setup, last error: " + e.getCause());
                LOGGER.info("Waiting for the group coordinator: {}", e.getCause().toString());
                Thread.sleep(1000);
            }
        }
    }

    /**
     * Commits offset 0 on every partition of {@code topicsPerGroup} topics per group, spread
     * deterministically over all topics.
     *
     * <p>{@code createTopics} returns before the broker has created every partition's log, and
     * until then a commit fails with {@code UnknownTopicOrPartitionException}, so failed groups
     * are retried until they all succeed or the deadline passes.
     */
    private static void commitGroupOffsets(int topics, int partitions, int groups, int topicsPerGroup, long deadlineNs)
            throws InterruptedException {
        Map<String, Map<TopicPartition, OffsetAndMetadata>> pending = new HashMap<>();

        for (int g = 0; g < groups; g++) {
            pending.put(GROUP_PREFIX + g, groupOffsets(g, topics, partitions, topicsPerGroup));
        }

        while (!pending.isEmpty()) {
            assertTrue(System.nanoTime() < deadlineNs, pending.size() + " groups still failing to commit "
                    + POPULATE_TIMEOUT_MS + " ms after the start of the setup");
            Map<String, KafkaFuture<Void>> inFlight = new HashMap<>();
            for (Map.Entry<String, Map<TopicPartition, OffsetAndMetadata>> e : pending.entrySet()) {
                inFlight.put(e.getKey(), admin.alterConsumerGroupOffsets(e.getKey(), e.getValue()).all());
                if (inFlight.size() == GROUP_BATCH) {
                    break;
                }
            }
            int failed = 0;
            String firstFailure = null;
            for (Map.Entry<String, KafkaFuture<Void>> e : inFlight.entrySet()) {
                try {
                    e.getValue().get();
                    pending.remove(e.getKey());
                } catch (ExecutionException ex) {
                    failed++;
                    if (firstFailure == null) {
                        firstFailure = ex.getCause().getClass().getSimpleName();
                    }
                }
            }
            if (failed == 0) {
                LOGGER.info("Committed offsets for {}/{} groups", groups - pending.size(), groups);
            } else {
                LOGGER.info("Committed offsets for {}/{} groups, {} failed with {} and are retried",
                        groups - pending.size(), groups, failed, firstFailure);
                // Give the broker time to finish creating partition logs.
                Thread.sleep(1000);
            }
        }
    }

    /**
     * @return offset 0 on every partition of the {@code topicsPerGroup} topics group {@code g}
     *         commits on, picked by a multiplier coprime with the usual topic counts so that the
     *         groups spread over all topics
     */
    private static Map<TopicPartition, OffsetAndMetadata> groupOffsets(int g, int topics, int partitions, int topicsPerGroup) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();

        for (int k = 0; k < topicsPerGroup; k++) {
            // 7919 is a prime: multiplying by it scatters a group's topics instead of taking neighbours
            // (plain "% topics" would spread the groups just as evenly). The topic count must not be a
            // multiple of 7919, or every group would commit to perf-topic-0 only.
            String topic = TOPIC_PREFIX + (int) (((long) g * topicsPerGroup + k) * 7919 % topics);
            for (int p = 0; p < partitions; p++) {
                offsets.put(new TopicPartition(topic, p), new OffsetAndMetadata(0));
            }
        }
        return offsets;
    }

    /**
     * Writes the end of every broker's log next to the other results, so a failure on CI can be
     * looked into from the archived results. Best effort: a failure to save is only logged.
     */
    private static void saveBrokerLog(Scenario scenario) {
        if (kafka == null) {
            return;
        }
        Path dir = Path.of(System.getProperty("sova.perf.outputDir", "target/sova-perf"));
        String name = scenario.toString().replaceAll("[^A-Za-z0-9]+", "-");
        kafka.getNodes().forEach(node -> {
            try {
                String log = node.getLogs();
                Files.createDirectories(dir);
                Path file = dir.resolve("broker-" + name + "-" + node.getContainerName().replace("/", "") + ".log");
                Files.writeString(file, log.substring(Math.max(0, log.length() - BROKER_LOG_TAIL_CHARS)), StandardCharsets.UTF_8);
                LOGGER.info("Saved the end of the broker log to {}", file);
            } catch (IOException | RuntimeException e) {
                LOGGER.warn("Saving the broker log failed", e);
            }
        });
    }

    /** Appends a row to the Markdown table of the CI job summary, writing its header first. */
    private static void appendSummaryRow(String row) throws IOException {
        Path dir = Files.createDirectories(Path.of(System.getProperty("sova.perf.outputDir", "target/sova-perf")));
        Path file = dir.resolve("summary-collection.md");

        if (Files.notExists(file)) {
            Files.write(file, List.of("## Collection", "",
                    "| Scenario | Admin clients | Avg cycle | Expected | Limit | Slowest | Pre-render | Compressed | Scrape uncompressed |",
                    "|---|--:|--:|--:|--:|--:|--:|--:|--:|"), StandardCharsets.UTF_8);
        }

        Files.write(file, List.of(row), StandardCharsets.UTF_8, StandardOpenOption.APPEND);
    }

    private static long msSince(long startNs) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
    }
}
