/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.perf.utils;

import java.io.IOException;
import java.io.PrintWriter;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryUsage;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Samples the JVM Sova runs in, which in the perf IT is the test JVM, into two CSV files.
 *
 * <p>Every value is cumulative (CPU time, GC count and time), so the rate over any window, such
 * as one collection cycle from {@code cycles.csv}, is the difference of two rows.
 *
 * <ul>
 *     <li>{@code sova-jvm.csv}: process CPU time, heap used and committed, GC count and time</li>
 *     <li>{@code sova-threads.csv}: CPU time per platform thread, which includes the Admin client
 *         network threads ({@code kafka-admin-client-thread | ...}) and the carrier threads
 *         ({@code ForkJoinPool-...-worker-...}) the virtual collection threads run on</li>
 * </ul>
 */
final class JvmSampler implements Runnable {
    private static final Logger LOGGER = LoggerFactory.getLogger(JvmSampler.class);
    /** Sizes are logged in megabytes, as decimal multiples of a byte. */
    private static final long BYTES_PER_MB = 1_000_000L;

    private final PrintWriter jvm;
    private final PrintWriter threads;
    private final ThreadMXBean threadBean = ManagementFactory.getThreadMXBean();
    private final com.sun.management.OperatingSystemMXBean os =
            (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private boolean failed;

    JvmSampler(Path dir) throws IOException {
        this.jvm = Csv.open(dir.resolve("sova-jvm.csv"),
                "epoch_ms,process_cpu_ms,heap_used_mb,heap_committed_mb,gc_count,gc_time_ms");
        this.threads = Csv.open(dir.resolve("sova-threads.csv"), "epoch_ms,thread,cpu_ms");
    }

    @Override
    public void run() {
        try {
            long now = System.currentTimeMillis();
            MemoryUsage heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
            long gcCount = 0;
            long gcTimeMs = 0;

            for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
                gcCount += Math.max(0, gc.getCollectionCount());
                gcTimeMs += Math.max(0, gc.getCollectionTime());
            }

            jvm.println(now + "," + TimeUnit.NANOSECONDS.toMillis(os.getProcessCpuTime()) + "," + heap.getUsed() / BYTES_PER_MB + ","
                    + heap.getCommitted() / BYTES_PER_MB + "," + gcCount + "," + gcTimeMs);
            jvm.flush();

            long[] ids = threadBean.getAllThreadIds();
            ThreadInfo[] infos = threadBean.getThreadInfo(ids);

            for (int i = 0; i < ids.length; i++) {
                long cpuNs = threadBean.getThreadCpuTime(ids[i]);
                if (infos[i] != null && cpuNs > 0) {
                    threads.println(now + "," + Csv.quote(infos[i].getThreadName()) + "," + TimeUnit.NANOSECONDS.toMillis(cpuNs));
                }
            }

            threads.flush();
        } catch (RuntimeException e) {
            // A sampler must never fail the test, and once is enough to know it does not work
            if (!failed) {
                failed = true;
                LOGGER.warn("Sampling the Sova JVM failed, later failures are not logged", e);
            }
        }
    }

    void close() {
        jvm.close();
        threads.close();
    }
}
