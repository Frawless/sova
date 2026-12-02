/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.strimzi.sova.config.SovaConfig;
import io.strimzi.sova.http.HttpServers;
import io.strimzi.sova.kafka.KafkaAdminClient;
import io.strimzi.sova.metrics.BuildInfo;
import io.strimzi.sova.metrics.collectors.MetricsCollector;
import io.strimzi.sova.metrics.MetricsRegistry;

/**
 * Application entry point.
 *
 * <p>Wires all components together, starts the periodic collection scheduler on a virtual thread,
 * and starts the two JDK built-in HTTP listeners owned by {@link HttpServers}:
 * <ul>
 *   <li>Metrics listener on the configured metrics port serving {@code GET /metrics}</li>
 *   <li>Management listener on the configured management port serving {@code GET /healthy}
 *       and {@code GET /ready}</li>
 * </ul>
 *
 * <p>A JVM shutdown hook stops the listeners, the scheduler, and the Kafka AdminClient — in that
 * order, so no new scrape can arrive while collection is being torn down.
 */
public class Main {
    private static final Logger LOGGER = LoggerFactory.getLogger(Main.class);

    private static final Duration SHUTDOWN_TIMEOUT = Duration.ofSeconds(5);
    private static final int DEFAULT_ADMIN_POOL_SIZE = 4;

    /**
     * Private constructor — utility class, not to be instantiated.
     */
    private Main() {}

    /**
     * Application entry point.
     *
     * @param args command-line arguments (unused)
     * @throws IOException if binding either listener fails
     */
    public static void main(String[] args) throws IOException {
        BuildInfo buildInfo = BuildInfo.load();
        // Log details about Sova build info
        LOGGER.info(buildInfo.toString());

        SovaConfig config = new SovaConfig();
        // Effective config for whoever debugs a pod. Names only: SovaConfig prints the keys of the
        // Kafka client properties, never their values, which can carry credentials.
        LOGGER.info(config.toString());

        // Proof of concept toggle, not part of SovaConfig: how many Admin clients the collection
        // splits its large calls over, 1 for a single client as before
        int adminPoolSize = adminPoolSize(System.getenv("STRIMZI_ADMIN_CLIENT_POOL_SIZE"));
        List<Admin> admins = KafkaAdminClient.createPool(config, adminPoolSize);
        // Proof of concept toggle, not part of SovaConfig: render the scrape response once per
        // cycle (default), or on every scrape as before with STRIMZI_PRERENDER_METRICS=false
        boolean prerender = !"false".equalsIgnoreCase(System.getenv("STRIMZI_PRERENDER_METRICS"));
        LOGGER.info("Pre-rendering of the scrape response: {}", prerender);
        MetricsRegistry registry = new MetricsRegistry(buildInfo, prerender);
        MetricsCollector collector = new MetricsCollector(admins, registry, config);

        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().factory());
        // Fixed delay, not fixed rate: a cycle makes several sequential AdminClient calls, each
        // bounded by default.api.timeout.ms, so a slow cluster can push one cycle past the
        // interval. At a fixed rate the next cycle would then start immediately with no gap,
        // piling AdminClient load onto a cluster that is already struggling.
        scheduler.scheduleWithFixedDelay(
                collector::collect,
                0,
                config.getCollectIntervalMs(),
                TimeUnit.MILLISECONDS);

        HttpServers servers = prerender
                ? HttpServers.start(config.getMetricsPort(), config.getManagementPort(), registry)
                : HttpServers.start(config.getMetricsPort(), config.getManagementPort(), registry.prometheusRegistry());

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> shutdown(servers, scheduler, admins), "sova-shutdown"));
    }

    private static void shutdown(HttpServers servers, ScheduledExecutorService scheduler, List<Admin> admins) {
        LOGGER.info("Shutting down...");
        servers.close();
        scheduler.shutdownNow();
        try {
            if (!scheduler.awaitTermination(SHUTDOWN_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
                LOGGER.warn("Collection scheduler did not terminate within {}", SHUTDOWN_TIMEOUT);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        KafkaAdminClient.closeAll(admins, SHUTDOWN_TIMEOUT);
    }

    private static int adminPoolSize(String value) {
        if (value == null || value.isBlank()) {
            return DEFAULT_ADMIN_POOL_SIZE;
        }
        try {
            int size = Integer.parseInt(value.trim());
            if (size >= 1) {
                return size;
            }
        } catch (NumberFormatException e) {
            // reported below
        }
        throw new IllegalArgumentException("STRIMZI_ADMIN_CLIENT_POOL_SIZE must be a positive integer, was " + value);
    }
}
