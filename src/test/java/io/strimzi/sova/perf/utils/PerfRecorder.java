/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.perf.utils;

import java.io.IOException;
import java.io.PrintWriter;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.text.ParseException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;

import jdk.jfr.Configuration;
import jdk.jfr.Recording;

/**
 * Records what a perf IT run needs for analysis afterwards, into one directory per run.
 *
 * <p>Started right before the collection cycles and closed right after them, so the scrape and
 * render measurements that follow are not part of it. Everything is best effort: a part that
 * fails logs one warning and the run goes on, because the profile must never fail the test.
 *
 * <ul>
 *     <li>{@code run-info.txt}: scenario, pool size, CPUs, heap, JVM arguments</li>
 *     <li>{@code cycles.csv}: start and end of every cycle, to window everything else by</li>
 *     <li>{@code sova.jfr}: JFR profile of the JVM Sova runs in; CPU samples, allocations, GC,
 *         thread CPU load every second</li>
 *     <li>{@code sova-jvm.csv}, {@code sova-threads.csv}: see {@link JvmSampler}</li>
 *     <li>{@code admin-metrics.csv}: every metric of every Admin client after each cycle,
 *         among them how the network thread spent its time (io-ratio, io-wait-ratio) and request
 *         latency and counts per broker</li>
 *     <li>{@code sova-debug.log}: Sova logs at DEBUG, including the time of every collection phase</li>
 *     <li>{@code broker-containers.csv}, {@code broker-N.jfr}: see {@link BrokerProfiler}</li>
 *     <li>{@code views/}: {@code jfr view} reports of every recording, readable without tools</li>
 * </ul>
 */
public final class PerfRecorder implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(PerfRecorder.class);
    /** Sizes are logged in megabytes, as decimal multiples of a byte. */
    private static final long BYTES_PER_MB = 1_000_000L;
    private static final List<String> VIEWS = List.of("hot-methods", "allocation-by-class", "thread-cpu-load",
            "gc", "gc-pauses", "cpu-load", "container-cpu-throttling");

    private final Path dir;
    private final ScheduledExecutorService jvmScheduler;
    private final ScheduledExecutorService brokerScheduler;
    private final JvmSampler jvmSampler;
    private final BrokerProfiler brokerProfiler;
    private final PrintWriter cycles;
    private final PrintWriter adminMetrics;
    private final Recording recording;
    private final DebugLog debugLog;

    private PerfRecorder(Path dir, List<? extends GenericContainer<?>> nodes, Map<String, Object> runInfo)
            throws IOException, ParseException {
        this.dir = Files.createDirectories(dir);

        StringBuilder info = new StringBuilder();
        runInfo.forEach((k, v) -> info.append(k).append('=').append(v).append('\n'));
        info.append("cpus=").append(Runtime.getRuntime().availableProcessors()).append('\n')
            .append("maxHeapMb=").append(Runtime.getRuntime().maxMemory() / BYTES_PER_MB).append('\n')
            .append("java=").append(System.getProperty("java.version")).append('\n')
            .append("jvmArgs=").append(ManagementFactory.getRuntimeMXBean().getInputArguments())
            .append('\n');
        Files.writeString(dir.resolve("run-info.txt"), info);

        // What has been started so far, undone in reverse order if a later part fails: start()
        // then returns null, so nobody could close it, and the scheduler threads would keep the
        // JVM alive
        List<Runnable> started = new ArrayList<>();
        try {
            this.cycles = Csv.open(dir.resolve("cycles.csv"), "cycle,start_epoch_ms,end_epoch_ms,duration_ms");
            started.add(cycles::close);
            this.adminMetrics = Csv.open(dir.resolve("admin-metrics.csv"), "cycle,client,group,name,tags,value");
            started.add(adminMetrics::close);

            this.debugLog = DebugLog.start(dir.resolve("sova-debug.log"));
            started.add(debugLog::close);

            this.recording = new Recording(Configuration.getConfiguration("profile"));
            started.add(recording::close);
            recording.setName("sova-perf");
            recording.setToDisk(true);
            recording.setDestination(dir.resolve("sova.jfr"));
            recording.enable("jdk.ThreadCPULoad").withPeriod(Duration.ofSeconds(1));
            recording.start();

            this.jvmSampler = new JvmSampler(dir);
            started.add(jvmSampler::close);
            this.jvmScheduler = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "sova-perf-jvm"));
            started.add(() -> stop(this.jvmScheduler));
            jvmScheduler.scheduleAtFixedRate(jvmSampler, 0, 1, TimeUnit.SECONDS);

            this.brokerProfiler = new BrokerProfiler(dir, nodes);
            started.add(brokerProfiler::close);
            brokerProfiler.startJfr();

            // Its own thread: a stats call to the container runtime can take a second or more
            this.brokerScheduler = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "sova-perf-broker"));
            brokerScheduler.scheduleWithFixedDelay(brokerProfiler, 0, 1, TimeUnit.SECONDS);
        } catch (IOException | ParseException | RuntimeException e) {
            for (int i = started.size() - 1; i >= 0; i--) {
                try {
                    started.get(i).run();
                } catch (RuntimeException undoFailure) {
                    e.addSuppressed(undoFailure);
                }
            }
            throw e;
        }

        LOGGER.info("Recording the run into {}", dir.toAbsolutePath());
    }

    /**
     * Starts recording, or returns {@code null} when the recording cannot be started, after a
     * warning: the test then runs without it.
     *
     * @param parent  directory the run directory is created in
     * @param runName name of the run, made safe for a directory name and prefixed with the time
     * @param nodes   the Kafka node containers
     * @param runInfo what to write into {@code run-info.txt}
     * @return the recorder, or {@code null}
     */
    public static PerfRecorder start(Path parent, String runName, List<? extends GenericContainer<?>> nodes,
                                     Map<String, Object> runInfo) {
        String name = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")) + "-"
                + runName.replaceAll("[^A-Za-z0-9]+", "-");
        try {
            return new PerfRecorder(parent.resolve(name), nodes, runInfo);
        } catch (IOException | ParseException | RuntimeException e) {
            LOGGER.warn("Recording the run could not be started, the test runs without it", e);
            return null;
        }
    }

    /**
     * Records one finished cycle and the Admin client metrics after it.
     *
     * @param cycle       index of the cycle
     * @param startEpochMs when it started
     * @param endEpochMs   when it ended
     * @param admins      the clients Sova collected with
     */
    public void cycle(int cycle, long startEpochMs, long endEpochMs, List<Admin> admins) {
        cycles.println(cycle + "," + startEpochMs + "," + endEpochMs + "," + (endEpochMs - startEpochMs));
        cycles.flush();
        try {
            for (int client = 0; client < admins.size(); client++) {
                for (Map.Entry<MetricName, ? extends Metric> e : admins.get(client).metrics().entrySet()) {
                    if (e.getValue().metricValue() instanceof Number value) {
                        MetricName n = e.getKey();
                        adminMetrics.println(cycle + "," + client + "," + n.group() + "," + n.name() + ","
                                + Csv.quote(n.tags().toString()) + "," + value);
                    }
                }
            }
            adminMetrics.flush();
        } catch (RuntimeException e) {
            LOGGER.warn("Recording the Admin client metrics failed", e);
        }
    }

    /** Stops every part, then writes the {@code jfr view} reports. */
    @Override
    public void close() {
        stop(jvmScheduler);
        stop(brokerScheduler);
        // The Sova side first, so it is complete whatever happens with the broker side
        List<Path> recordings = new ArrayList<>();
        try {
            recording.stop();
            recordings.add(dir.resolve("sova.jfr"));
        } catch (RuntimeException e) {
            LOGGER.warn("Stopping the Sova recording failed", e);
        } finally {
            recording.close();
        }
        jvmSampler.close();
        cycles.close();
        adminMetrics.close();
        debugLog.close();

        recordings.addAll(brokerProfiler.dumpJfr(dir));
        brokerProfiler.close();
        writeViews(recordings);
        LOGGER.info("Recorded the run into {}", dir.toAbsolutePath());
    }

    private static void stop(ScheduledExecutorService scheduler) {
        scheduler.shutdownNow();
        try {
            if (!scheduler.awaitTermination(15, TimeUnit.SECONDS)) {
                LOGGER.warn("A perf sampler did not stop in time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void writeViews(List<Path> recordings) {
        Path jfr = Path.of(System.getProperty("java.home"), "bin", "jfr");
        try {
            Path views = Files.createDirectories(dir.resolve("views"));
            for (Path recording : recordings) {
                String base = recording.getFileName().toString().replace(".jfr", "");
                for (String view : VIEWS) {
                    Process process = new ProcessBuilder(jfr.toString(), "view", "--width", "200", view, recording.toString())
                            .redirectErrorStream(true)
                            .redirectOutput(views.resolve(base + "-" + view + ".txt").toFile())
                            .start();
                    if (!process.waitFor(2, TimeUnit.MINUTES)) {
                        process.destroyForcibly();
                    }
                }
            }
        } catch (IOException e) {
            LOGGER.warn("Writing the jfr view reports failed, run jfr view on the recordings instead", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
