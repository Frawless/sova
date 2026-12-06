/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.metrics;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.instrumentation.jvm.JvmMetrics;
import io.prometheus.metrics.model.registry.MultiCollector;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import io.prometheus.metrics.model.snapshots.InfoSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;

/**
 * Holds the most recently collected {@link MetricSnapshot} in a {@code volatile} field and
 * registers a single {@link MultiCollector} with the Prometheus registry.
 *
 * <p>{@link #update(MetricSnapshot)} is one reference swap; every render reads that reference
 * once and writes all Kafka families from it, see {@link #render(MetricSnapshot)}. This makes a scrape
 * atomic — it reflects exactly one collection cycle — and makes series disappear when they
 * leave the cluster, because nothing is carried over from the previous call.
 *
 * <p>{@code sova_collection_failures_total} and {@code sova_collection_duration_seconds} are
 * process-level series registered directly on the registry, not part of {@link MetricSnapshot}, so
 * invariant 6 (a scrape serves exactly one cycle) applies only to the Kafka series.
 */
public final class MetricsRegistry {
    private static final Logger LOGGER = LoggerFactory.getLogger(MetricsRegistry.class);
    /** Sizes are logged in megabytes, as decimal multiples of a byte. */
    private static final long BYTES_PER_MB = 1_000_000L;

    /**
     * Every family, rendered by the library on each scrape: the reference the pre-rendered
     * response is checked and measured against.
     *
     * <p>Deliberately not {@code PrometheusRegistry.defaultRegistry}: a JVM-global registry means
     * construction order decides whether anything else registered there survives, and the only
     * way to make repeated construction safe is to clear it, which silently drops whatever that
     * other party registered. Owning the instance makes both problems go away.
     */
    private final PrometheusRegistry prometheusRegistry = new PrometheusRegistry();

    /**
     * What a scrape serves before the first collection cycle completes: no brokers, no topics,
     * no consumer groups. Readiness does not wait for a cycle, so this is what a scrape
     * that races startup sees, with the last-success timestamp reading 0.
     */
    private static final MetricSnapshot EMPTY = new MetricSnapshot(
        0,
        Map.of(),
        Map.of(),
        Map.of(),
        Map.of(),
        Map.of(),
        Map.of(),
        Map.of(),
        Map.of(),
        Map.of(),
        Map.of(),
        Map.of(),
        0L);

    /**
     * The most recently collected cycle. Written by {@link #update(MetricSnapshot)} and read once
     * per scrape; the single volatile reference swap is what makes a scrape atomic.
     */
    private volatile MetricSnapshot current = EMPTY;

    /**
     * The constant build-info family. Built once at construction; nothing about it changes
     * between scrapes.
     */
    private final InfoSnapshot infoSnapshot;

    private final Counter collectionFailures = Counter.builder()
        .name("sova_collection_failures")
        .help("Collection cycles that ended without publishing a snapshot")
        .build();

    private final Gauge collectionDuration = Gauge.builder()
        .name("sova_collection_duration_seconds")
        .help("Duration of the last finished collection cycle, successful or failed")
        .build();

    private final Gauge renderDuration = Gauge.builder()
        .name("sova_render_duration_seconds")
        .help("Duration of the last rendering of the Kafka series into the prepared scrape response")
        .build();

    /**
     * The small, cheap families that are rendered on every scrape: the {@code sova_collection_*}
     * series and the JVM and process instrumentation. With pre-rendering, a scrape serves the
     * prepared Kafka response followed by these, so they are never older than the scrape.
     */
    private final PrometheusRegistry processRegistry = new PrometheusRegistry();

    /** Whether {@link #update(MetricSnapshot)} renders the prepared scrape response. */
    private final boolean prerender;

    /** The prepared scrape response for {@link #current}, or for an older cycle while a render runs. */
    private volatile RenderedResponse rendered;
    /** Renders one cycle at a time, off the collection thread; {@code null} without pre-rendering. */
    private final ExecutorService renderer;
    /** The cycle {@link #rendered} was last rendered from; touched only by {@link #renderer}. */
    private MetricSnapshot lastRendered;

    /**
     * Constructs the registry with the build metadata of the running application, without
     * pre-rendering.
     *
     * @see #MetricsRegistry(BuildInfo, boolean)
     */
    public MetricsRegistry() {
        this(BuildInfo.load(), false);
    }

    /**
     * Constructs the registry, registering the single {@link MultiCollector} plus the JVM and
     * process instrumentation.
     *
     * @param buildInfo the build metadata to expose in {@code sova_build_info}
     * @param prerender whether every published cycle is rendered once into a prepared scrape
     *                  response, see {@link #rendered()}
     */
    public MetricsRegistry(BuildInfo buildInfo, boolean prerender) {
        this.infoSnapshot = MetricsSnapshotRenderer.buildInfo(buildInfo);
        this.prerender = prerender;
        processRegistry.register(collectionFailures);
        processRegistry.register(collectionDuration);
        if (prerender) {
            processRegistry.register(renderDuration);
        }
        // process_* and jvm_* families
        JvmMetrics.builder().register(processRegistry);
        // The full registry is the Kafka families followed by the process ones, so the tests and
        // the render perf IT see every family, and the JVM instrumentation, which installs GC
        // listeners per registry, is registered only once.
        prometheusRegistry.register(this::collectSnapshots);
        prometheusRegistry.register((MultiCollector) processRegistry::scrape);
        if (prerender) {
            rendered = render(current);
            lastRendered = current;
            renderer = Executors.newSingleThreadExecutor(Thread.ofVirtual().name("sova-render").factory());
        } else {
            renderer = null;
        }
    }

    /**
     * @return every family, rendered by the library on each scrape; for tests and measurements
     */
    public PrometheusRegistry prometheusRegistry() {
        return prometheusRegistry;
    }

    /**
     * @return the registry of the families rendered on every scrape, which a pre-rendered scrape
     *         appends to {@link #rendered()}
     */
    public PrometheusRegistry processRegistry() {
        return processRegistry;
    }

    /**
     * @return the prepared scrape response of the latest rendered cycle, or {@code null} when
     *         pre-rendering is off
     */
    public RenderedResponse rendered() {
        return rendered;
    }

    /**
     * Publishes a freshly collected cycle.
     *
     * <p>One volatile reference write. A scrape reads that reference once and builds every family
     * from it, so a scrape always reflects exactly one cycle, and a series that left the cluster
     * leaves the scrape with it. Two overlapping cycles resolve to whichever wrote last — whole,
     * never blended — so no lock is needed here.
     *
     * <p>With pre-rendering, the cycle is then rendered on a virtual thread, so the collection
     * thread does not wait for it. Scrapes keep serving the previous prepared response until the
     * render finishes; each render takes the newest cycle, so one published while a render runs
     * replaces any older one still waiting.
     *
     * @param snapshot the freshly collected metric values
     */
    public void update(MetricSnapshot snapshot) {
        current = snapshot;
        if (prerender) {
            renderer.execute(this::renderLatest);
        }
    }

    /** Renders {@link #current}, unless an earlier task already rendered it. */
    private void renderLatest() {
        MetricSnapshot snapshot = current;
        if (snapshot == lastRendered) {
            return;
        }
        // Set first, so a cycle whose render fails is not retried by the tasks queued after it
        lastRendered = snapshot;
        try {
            long start = System.nanoTime();
            RenderedResponse next = render(snapshot);
            rendered = next;
            long nanos = System.nanoTime() - start;
            renderDuration.set(nanos / 1e9);
            LOGGER.debug("Rendered the scrape response in {} ms: {} MB of text, {} MB compressed",
                TimeUnit.NANOSECONDS.toMillis(nanos), next.uncompressedBytes() / BYTES_PER_MB,
                next.deflate().length / BYTES_PER_MB);
        } catch (RuntimeException e) {
            LOGGER.warn("Rendering the scrape response failed, the previous one keeps being served", e);
        }
    }

    /**
     * Renders the Kafka families of one cycle and {@code sova_build_info} into a prepared scrape
     * response.
     *
     * @param snapshot the cycle to render
     * @return the prepared response
     */
    public RenderedResponse render(MetricSnapshot snapshot) {
        MetricSnapshots sovaFamilies = MetricsSnapshotRenderer.sovaFamilies(snapshot, infoSnapshot);
        return RenderedResponse.render(out -> {
            // Written straight from the snapshot: building the library's object model of every
            // series first is most of the cost of a render on a large cluster
            SnapshotTextWriter.write(snapshot, sovaFamilies, out);
        }, snapshot.collectedAtMs());
    }

    /**
     * Renders the latest published cycle now, on the calling thread, whether or not pre-rendering
     * is on; for measuring what a render costs.
     *
     * @return the prepared response for the latest cycle
     */
    public RenderedResponse renderCurrent() {
        return render(current);
    }

    /**
     * Records a finished collection cycle: sets the duration gauge and, when the cycle ended
     * without publishing a snapshot, increments the failure counter. Not called for a cycle
     * interrupted by shutdown.
     *
     * @param duration  how long the cycle ran
     * @param succeeded whether the cycle published a snapshot
     */
    public void recordCycle(Duration duration, boolean succeeded) {
        collectionDuration.set(duration.toNanos() / 1e9);
        if (!succeeded) {
            collectionFailures.inc();
        }
    }

    /**
     * @return wall-clock time the currently served snapshot was collected, epoch millis;
     * {@code 0} until the first cycle has completed
     */
    public long lastCollectedAtMs() {
        return current.collectedAtMs();
    }

    /**
     * Builds the families for one scrape from a single read of {@link #current}.
     *
     * @return the metric families to expose
     */
    private MetricSnapshots collectSnapshots() {
        return MetricsSnapshotRenderer.from(current, infoSnapshot);
    }

}
