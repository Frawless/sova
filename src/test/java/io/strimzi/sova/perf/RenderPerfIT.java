/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.perf;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.lang.ref.Reference;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.function.Supplier;

import io.prometheus.metrics.config.EscapingScheme;
import io.prometheus.metrics.expositionformats.PrometheusTextFormatWriter;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import io.strimzi.sova.metrics.BuildInfo;
import io.strimzi.sova.metrics.MetricSnapshot;
import io.strimzi.sova.metrics.MetricsRegistry;
import io.strimzi.sova.metrics.RenderedResponse;
import io.strimzi.sova.perf.utils.SyntheticSnapshot;

/**
 * Measures what rendering one cycle into a scrape response costs, phase by phase, on a synthetic
 * snapshot of the size reported in issue #38. Needs no Kafka cluster.
 *
 * <p>Skipped unless {@code -Dsova.perf=true} is set. Run it without the coverage agent, which
 * instruments only Sova's own classes and so would skew a comparison with library code:
 * <pre>
 * mvn verify -Pfailsafe -Dskip.surefire=true -Djacoco.skip=true -DargLine=-Xmx6g -Dit.test=RenderPerfIT -Dsova.perf=true
 * </pre>
 *
 * <p>The heap is pinned to the 6 GB of the cluster in the issue, so the garbage collector behaves
 * the same from run to run. {@code -Dsova.perf.render.groups=<n>} sets the group count (default
 * 1800, the issue's cluster; 3600 doubles the lag series) and {@code -Dsova.perf.render.iterations=<n>}
 * the measured iterations per phase. Results go to {@code target/sova-perf/render-<time>-<n>-groups.txt}.
 */
@EnabledIfSystemProperty(named = "sova.perf", matches = "true")
class RenderPerfIT {
    private static final int WARMUPS = 2;
    private static final int GROUPS = Integer.getInteger("sova.perf.render.groups", 1800);
    private static final int ITERATIONS = Integer.getInteger("sova.perf.render.iterations", 5);

    private final List<String> report = new ArrayList<>();

    @Test
    void renderPhases() throws IOException {
        MetricSnapshot snapshot = SyntheticSnapshot.issue38(GROUPS);
        line("Snapshot: %,d topics, %,d partitions, %,d groups, %,d lag series; heap max %,d MB; %d iterations",
                snapshot.topicPartitionCounts().size(), snapshot.partitions().size(), snapshot.consumerGroupMembers().size(),
                snapshot.consumerGroupLags().size(), Runtime.getRuntime().maxMemory() / 1_000_000, ITERATIONS);

        MetricsRegistry registry = new MetricsRegistry(new BuildInfo("perf", "perf", "perf", "25"));
        registry.update(snapshot);
        long collectedAtMs = snapshot.collectedAtMs();

        // A scrape without pre-rendering: the library's object model of every series, then its text
        // writer. The model also holds the few process and JVM families, a scrape renders anyway.
        PrometheusRegistry scrape = registry.prometheusRegistry();
        line("Library path, scrape without pre-rendering:");
        line("Model retained: %,d MB", retainedMb(scrape::scrape));
        MetricSnapshots model = scrape.scrape();
        measure("1. build model", scrape::scrape);
        measure("2. write text, uncompressed", () -> countText(model));
        measure("3. write text + deflate", () -> RenderedResponse.render(model, collectedAtMs));
        output(measure("4. whole render (model + text + deflate)", () -> RenderedResponse.render(scrape.scrape(), collectedAtMs)));

        // What pre-rendering runs once per cycle: the text written straight from the snapshot
        line("Direct path, pre-rendering (MetricsRegistry.render):");
        output(measure("5. whole render (text + deflate)", () -> registry.render(snapshot)));

        Path dir = Files.createDirectories(Path.of("target", "sova-perf"));
        String time = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
        Files.write(dir.resolve("render-" + time + "-" + GROUPS + "-groups.txt"), report, StandardCharsets.UTF_8);
    }

    /**
     * Runs one phase a few times unmeasured and then {@link #ITERATIONS} times, and records the
     * median duration and the bytes it allocated on this thread.
     */
    private <T> T measure(String phase, Supplier<T> task) {
        T result = null;
        for (int i = 0; i < WARMUPS; i++) {
            result = task.get();
        }
        long[] ms = new long[ITERATIONS];
        long[] allocatedMb = new long[ITERATIONS];
        for (int i = 0; i < ITERATIONS; i++) {
            long allocatedBefore = allocatedBytes();
            long start = System.nanoTime();
            result = task.get();
            ms[i] = (System.nanoTime() - start) / 1_000_000;
            allocatedMb[i] = (allocatedBytes() - allocatedBefore) / 1_000_000;
        }
        Arrays.sort(ms);
        Arrays.sort(allocatedMb);
        line("%-45s median %,7d ms (min %,d, max %,d), allocated %,6d MB", phase, ms[ITERATIONS / 2], ms[0],
                ms[ITERATIONS - 1], allocatedMb[ITERATIONS / 2]);
        return result;
    }

    private void output(RenderedResponse response) {
        line("Output: %,d MB of text, %,d MB compressed", response.uncompressedBytes() / 1_000_000,
                response.deflate().length / 1_000_000);
    }

    private void line(String format, Object... args) {
        String text = String.format(Locale.ROOT, format, args);
        report.add(text);
        System.out.println("[render-perf] " + text);
    }

    private static long allocatedBytes() {
        return ((com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean())
                .getThreadAllocatedBytes(Thread.currentThread().threadId());
    }

    /** Heap in use after a GC with the built object alive, minus without it; a rough figure. */
    private static long retainedMb(Supplier<Object> build) {
        long before = usedAfterGc();
        Object kept = build.get();
        long retained = usedAfterGc() - before;
        // Keeps the object reachable until after the second measurement
        Reference.reachabilityFence(kept);
        return retained / 1_000_000;
    }

    @SuppressWarnings("java:S1215") // An explicit GC is the point of the measurement
    private static long usedAfterGc() {
        for (int i = 0; i < 3; i++) {
            System.gc();
        }
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }

    /** Writes the text of the model into a stream that only counts it. */
    private static long countText(MetricSnapshots model) {
        long[] count = new long[1];
        OutputStream counting = new OutputStream() {
            @Override
            public void write(int b) {
                count[0]++;
            }

            @Override
            public void write(byte[] b, int off, int len) {
                count[0] += len;
            }
        };
        try {
            PrometheusTextFormatWriter.create().write(counting, model, EscapingScheme.DEFAULT);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return count[0];
    }
}
