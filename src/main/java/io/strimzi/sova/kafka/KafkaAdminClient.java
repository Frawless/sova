/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.strimzi.sova.config.SovaConfig;

/**
 * Factory that creates the {@link Admin} client used for all Kafka metadata queries.
 *
 * <p>Bootstrap servers, security (TLS, SASL) and any other client setting come from the
 * {@code STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION} environment variable (Kafka client properties,
 * one {@code key=value} per line); its entries are passed to the client as they are.
 *
 * <p>Threading: the produced {@code Admin} instance is a thread-safe Kafka client.
 */
public class KafkaAdminClient {
    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaAdminClient.class);

    /**
     * Private constructor — utility class, not to be instantiated.
     */
    private KafkaAdminClient() {
    }

    /**
     * Creates the {@link Admin} instance from the given config.
     *
     * @param config application configuration
     * @return configured {@link Admin} client
     */
    public static Admin create(SovaConfig config) {
        Properties props = buildProperties(config);
        LOGGER.info("Creating Kafka AdminClient for bootstrap: {} (topic.regex={}, group.regex={}, collect.interval={}ms)",
            props.getProperty(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG), config.getTopicPattern(),
            config.getGroupPattern(), config.getCollectIntervalMs());
        return Admin.create(props);
    }

    /**
     * Creates a pool of {@link Admin} instances from the given config.
     *
     * <p>An Admin client keeps one connection per broker and sends one request at a time on it,
     * so requests from one client queue per broker. The collectors split their large calls across
     * the pool, so that with {@code size} clients up to {@code size} requests run per broker at
     * once. A pool of one issues exactly the requests a single client did.
     *
     * <p>When the configuration sets {@code client.id}, every client gets it with an index
     * suffix, so that their metrics and JMX registrations do not clash. When it is not set, Kafka
     * generates a distinct id per client anyway.
     *
     * @param config application configuration
     * @param size   number of clients, at least 1
     * @return the clients; if creating one of them fails, those already created are closed
     */
    public static List<Admin> createPool(SovaConfig config, int size) {
        if (size < 1) {
            throw new IllegalArgumentException("Admin client pool size must be at least 1, was " + size);
        }
        if (size == 1) {
            return List.of(create(config));
        }
        Properties base = buildProperties(config);
        String clientId = base.getProperty(CommonClientConfigs.CLIENT_ID_CONFIG);
        LOGGER.info("Creating {} Kafka AdminClients for bootstrap: {} (topic.regex={}, group.regex={}, collect.interval={}ms)",
            size, base.getProperty(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG), config.getTopicPattern(),
            config.getGroupPattern(), config.getCollectIntervalMs());
        List<Admin> admins = new ArrayList<>(size);
        boolean created = false;
        try {
            for (int i = 0; i < size; i++) {
                Properties props = new Properties();
                props.putAll(base);
                if (clientId != null) {
                    props.setProperty(CommonClientConfigs.CLIENT_ID_CONFIG, clientId + "-" + i);
                }
                admins.add(Admin.create(props));
            }
            created = true;
            return List.copyOf(admins);
        } finally {
            // A failed creation leaves no client behind; the exception propagates as it was
            if (!created) {
                closeAll(admins, Duration.ZERO);
            }
        }
    }

    /**
     * Closes every client, all within one shared timeout rather than one timeout each.
     *
     * @param admins  the clients to close
     * @param timeout how long all of them together may take
     */
    public static void closeAll(List<Admin> admins, Duration timeout) {
        long deadlineNs = System.nanoTime() + timeout.toNanos();
        for (Admin admin : admins) {
            try {
                admin.close(Duration.ofNanos(Math.max(0, deadlineNs - System.nanoTime())));
            } catch (RuntimeException e) {
                LOGGER.warn("Closing a Kafka AdminClient failed", e);
            }
        }
    }

    /**
     * Assembles the Kafka client properties from the given config.
     *
     * <p>The configured client properties are passed as they are. Sova adds no defaults: in
     * particular it does not set {@code default.api.timeout.ms}, so when the user leaves it out
     * Kafka's own default applies, including the automatic raise to {@code request.timeout.ms}.
     *
     * @param config application configuration
     * @return client properties
     */
    static Properties buildProperties(SovaConfig config) {
        // default.api.timeout.ms bounds one call; the cycle is bounded by the deadline in
        // MetricsCollector, derived from SovaConfig.getAdminApiTimeoutMs().
        return config.getKafkaAdminClientConfiguration();
    }
}
