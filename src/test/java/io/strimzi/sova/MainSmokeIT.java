/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.strimzi.sova.integration.KafkaTestResourceManager;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Starts the real {@link Main} in a child JVM, configured only through environment variables as
 * the operator does, and checks what an operator-deployed pod would expose.
 */
class MainSmokeIT {
    private static final Duration WAIT = Duration.ofSeconds(60);

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private static KafkaTestResourceManager kafkaManager;

    @TempDir
    Path tempDir;

    @BeforeAll
    static void startKafka() {
        kafkaManager = new KafkaTestResourceManager();
        kafkaManager.start();
    }

    @AfterAll
    static void stopKafka() {
        if (kafkaManager != null) {
            kafkaManager.stop();
        }
    }

    @Test
    void servesMetricsReportsReadyAndLogsOnlyTheKeysOfTheClientConfiguration() throws Exception {
        int metricsPort = freePort();
        int managementPort = freePort();
        Path log = tempDir.resolve("sova.log");
        // sasl.jaas.config stands in for a credential: Sova must log the key, never the value.
        Process sova = startSova(metricsPort, managementPort,
                Map.of("STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION",
                        "bootstrap.servers=" + kafkaManager.getBootstrapServers() + "\n"
                        + "client.id=sova-smoke-it\nsasl.jaas.config=top-secret-credentials\n"),
                log);
        try {
            awaitStatus(managementPort, "/ready", 200);
            // Readiness no longer waits for a cycle, so wait for the first one explicitly.
            HttpResponse<String> metrics = awaitMetric(metricsPort, "kafka_brokers 1.0");

            assertEquals(200, get(managementPort, "/healthy").statusCode());
            assertEquals(200, metrics.statusCode());
            // The management port must not expose the metrics.
            assertEquals(404, get(managementPort, "/metrics").statusCode());

            String output = Files.readString(log);
            assertTrue(output.contains("client.id") && output.contains("sasl.jaas.config"),
                    "the keys of the client configuration must be logged, was: " + output);
            assertFalse(output.contains("top-secret-credentials"),
                    "the values of the client configuration must never be logged, was: " + output);
        } finally {
            sova.destroy();
            sova.waitFor();
        }
    }

    @Test
    void isLiveAndReadyEvenWhenTheClusterIsUnreachable() throws Exception {
        int metricsPort = freePort();
        int managementPort = freePort();
        // Nothing listens on this port: the first cycle can never succeed.
        Process sova = startSova(metricsPort, managementPort,
                Map.of("STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION",
                        "bootstrap.servers=localhost:" + freePort() + "\n"),
                null);
        try {
            awaitStatus(managementPort, "/healthy", 200);

            assertEquals(200, get(managementPort, "/ready").statusCode(),
                    "readiness is the HTTP server: a failing collection must not block the operator");
        } finally {
            sova.destroy();
            sova.waitFor();
        }
    }

    /**
     * Starts Sova in a child JVM.
     *
     * @param extraEnv additional environment variables for the child, including
     *                 {@code STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION} with {@code bootstrap.servers}
     * @param logFile  where to write the child's output, or {@code null} to inherit this process's
     */
    private static Process startSova(int metricsPort, int managementPort,
                                     Map<String, String> extraEnv, Path logFile) throws IOException {
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        // The coverage agent of this JVM, if it runs one, so that what the child runs is covered too.
        // The child writes its coverage when it exits, appending to the same file as this JVM.
        ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
                .filter(arg -> arg.startsWith("-javaagent:") && arg.contains("jacoco"))
                .forEach(command::add);
        command.addAll(List.of("-cp", System.getProperty("java.class.path"), Main.class.getName()));
        ProcessBuilder pb = new ProcessBuilder(command);
        Map<String, String> env = pb.environment();
        env.put("STRIMZI_METRICS_PORT", String.valueOf(metricsPort));
        env.put("STRIMZI_MANAGEMENT_PORT", String.valueOf(managementPort));
        env.put("STRIMZI_COLLECT_INTERVAL_MS", "1000");
        env.putAll(extraEnv);
        pb.redirectErrorStream(true);
        pb.redirectOutput(logFile == null
                ? ProcessBuilder.Redirect.INHERIT
                : ProcessBuilder.Redirect.to(logFile.toFile()));

        return pb.start();
    }

    private static void awaitStatus(int port, String path, int expected) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        int last = -1;
        while (System.nanoTime() < deadline) {
            try {
                last = get(port, path).statusCode();
                if (last == expected) {
                    return;
                }
            } catch (IOException e) {
                // listener not up yet
                last = -1;
            }
            Thread.sleep(250);
        }
        throw new AssertionError("GET " + path + " on port " + port + " did not return " + expected
                + " within " + WAIT + ", last status " + last);
    }

    private static HttpResponse<String> awaitMetric(int port, String expected) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        String last = "";
        while (System.nanoTime() < deadline) {
            try {
                HttpResponse<String> res = get(port, "/metrics");
                last = res.body();
                if (res.statusCode() == 200 && last.contains(expected)) {
                    return res;
                }
            } catch (IOException e) {
                // listener not up yet
                last = "";
            }
            Thread.sleep(250);
        }
        throw new AssertionError("/metrics on port " + port + " did not contain '" + expected
                + "' within " + WAIT + ", last body: " + last);
    }

    private static HttpResponse<String> get(int port, String path) throws IOException, InterruptedException {
        return HTTP.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
