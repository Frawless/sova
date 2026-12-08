/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.perf.utils;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;

import com.github.dockerjava.api.async.ResultCallback;
import com.github.dockerjava.api.model.CpuStatsConfig;
import com.github.dockerjava.api.model.Statistics;

/**
 * Profiles the Kafka node containers: resource usage from the container runtime, and a JFR
 * recording of each node's JVM.
 *
 * <p>{@code broker-containers.csv} holds cumulative CPU time and CPU throttling, so the CPU limit
 * of the container shows up as throttled time when it is what holds the broker back, and memory
 * usage. The JFR recording is started and dumped with {@code jcmd} inside the container, which
 * the Strimzi Kafka image ships, so it covers the collection cycles only, not populating the
 * cluster, and needs no graceful shutdown of the broker.
 */
final class BrokerProfiler implements Runnable {
    private static final Logger LOGGER = LoggerFactory.getLogger(BrokerProfiler.class);
    /** Sizes are logged in megabytes, as decimal multiples of a byte. */
    private static final long BYTES_PER_MB = 1_000_000L;
    private static final String RECORDING = "sova-perf";
    private static final String IN_CONTAINER_FILE = "/tmp/sova-perf-broker.jfr";
    private static final int JCMD_ATTEMPTS = 3;

    private final List<? extends GenericContainer<?>> nodes;
    private final PrintWriter stats;
    private volatile boolean failed;

    BrokerProfiler(Path dir, List<? extends GenericContainer<?>> nodes) throws IOException {
        this.nodes = nodes;
        this.stats = Csv.open(dir.resolve("broker-containers.csv"),
                "epoch_ms,node,cpu_ms,throttled_periods,throttled_ms,memory_mb");
    }

    /** Samples every node container once; meant to run on its own thread, as a call can take a second. */
    @Override
    public void run() {
        for (int i = 0; i < nodes.size(); i++) {
            try {
                Statistics s = stats(nodes.get(i).getContainerId());
                if (s == null) {
                    continue;
                }
                stats.println(System.currentTimeMillis() + "," + i + "," + row(s));
                stats.flush();
            } catch (RuntimeException e) {
                warnOnce("Sampling broker container stats failed", e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /** The cumulative CPU, throttling and memory columns of one sample, -1 where the runtime gave none. */
    private static String row(Statistics s) {
        CpuStatsConfig cpu = s.getCpuStats();
        long cpuMs = cpu != null && cpu.getCpuUsage() != null ? nsToMs(cpu.getCpuUsage().getTotalUsage()) : -1;
        long throttledPeriods = -1;
        long throttledMs = -1;
        if (cpu != null && cpu.getThrottlingData() != null) {
            throttledPeriods = orMinusOne(cpu.getThrottlingData().getThrottledPeriods());
            throttledMs = nsToMs(cpu.getThrottlingData().getThrottledTime());
        }
        long memoryMb = s.getMemoryStats() != null && s.getMemoryStats().getUsage() != null
                ? s.getMemoryStats().getUsage() / BYTES_PER_MB : -1;
        return cpuMs + "," + throttledPeriods + "," + throttledMs + "," + memoryMb;
    }

    private static long nsToMs(Long ns) {
        return ns != null ? TimeUnit.NANOSECONDS.toMillis(ns) : -1;
    }

    private static long orMinusOne(Long value) {
        return value != null ? value : -1;
    }

    private static Statistics stats(String containerId) throws InterruptedException {
        AtomicReference<Statistics> result = new AtomicReference<>();
        ResultCallback.Adapter<Statistics> callback = new ResultCallback.Adapter<>() {
            @Override
            public void onNext(Statistics statistics) {
                result.set(statistics);
            }
        };
        DockerClientFactory.instance().client().statsCmd(containerId).withNoStream(true).exec(callback);
        callback.awaitCompletion(10, TimeUnit.SECONDS);

        try {
            callback.close();
        } catch (IOException e) {
            // Nothing left to read
        }

        return result.get();
    }

    /** Starts a JFR recording with the profile settings in every node's JVM. */
    void startJfr() {
        for (int i = 0; i < nodes.size(); i++) {
            jcmd(i, "JFR.start", "name=" + RECORDING, "settings=profile");
        }
    }

    /**
     * Dumps and stops every node's recording and copies it out of the container.
     *
     * @param dir where to put {@code broker-<node>.jfr}
     * @return the recordings copied out
     */
    List<Path> dumpJfr(Path dir) {
        List<Path> files = new ArrayList<>();
        for (int i = 0; i < nodes.size(); i++) {
            if (jcmd(i, "JFR.dump", "name=" + RECORDING, "filename=" + IN_CONTAINER_FILE)) {
                jcmd(i, "JFR.stop", "name=" + RECORDING);
                Path target = dir.resolve("broker-" + i + ".jfr");
                try {
                    nodes.get(i).copyFileFromContainer(IN_CONTAINER_FILE, target.toString());
                    files.add(target);
                } catch (RuntimeException e) {
                    warnOnce("Copying the broker recording out of the container failed", e);
                }
            }
        }
        return files;
    }

    /**
     * Runs jcmd on the Kafka JVM of one node; jcmd finds it by its main class. Retried, because the
     * container runtime API can drop the first exec with "failed to respond" on a stale connection.
     */
    private boolean jcmd(int node, String... command) {
        String[] args = new String[command.length + 2];
        args[0] = "jcmd";
        args[1] = "kafka.Kafka";
        System.arraycopy(command, 0, args, 2, command.length);
        for (int attempt = 1; attempt <= JCMD_ATTEMPTS; attempt++) {
            try {
                ExecResult result = nodes.get(node).execInContainer(args);
                if (result.getExitCode() != 0 || result.getStdout().contains("Exception")) {
                    LOGGER.warn("{} on node {} failed with exit code {}: {} {}", String.join(" ", args), node,
                            result.getExitCode(), result.getStdout(), result.getStderr());
                    return false;
                }
                return true;
            } catch (IOException | RuntimeException e) {
                if (attempt == JCMD_ATTEMPTS) {
                    warnOnce("Running jcmd in the broker container failed " + JCMD_ATTEMPTS + " times", e);
                    return false;
                }
                LOGGER.info("{} on node {} failed, retrying: {}", String.join(" ", args), node, e.toString());
                try {
                    Thread.sleep(1_000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        return false;
    }

    private void warnOnce(String message, Exception e) {
        // A profiler must never fail the test, and once is enough to know a part does not work
        if (!failed) {
            failed = true;
            LOGGER.warn("{}, later failures are not logged", message, e);
        }
    }

    void close() {
        stats.close();
    }
}
