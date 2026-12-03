/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.sova.kafka;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.strimzi.sova.config.SovaConfig;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Unit tests for {@link KafkaAdminClient}. The clients created here never connect: creating one
 * does not contact the cluster, and they are closed right away.
 */
class KafkaAdminClientTest {
    private Map<String, String> env;

    private static final String CLIENT_CONFIG_ENV = "STRIMZI_KAFKA_ADMIN_CLIENT_CONFIGURATION";

    @BeforeEach
    void setUp() {
        env = new HashMap<>();
        env.put(CLIENT_CONFIG_ENV, "bootstrap.servers=kafka:9092\n");
    }

    private Properties build() {
        return KafkaAdminClient.buildProperties(new SovaConfig(env::get));
    }

    @Test
    void minimalClientConfigurationAddsNothing() {
        Properties props = build();

        assertEquals("kafka:9092", props.getProperty(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG));
        assertNull(props.getProperty(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG));
        assertEquals(1, props.size());
    }

    /**
     * Without a user value, Kafka's own default applies, including its automatic raise to
     * {@code request.timeout.ms}; Sova must not pin it.
     */
    @Test
    void apiTimeoutIsNotSetWithoutAUserValue() {
        assertNull(build().getProperty(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG));
    }

    @Test
    void clientConfigurationEntriesAreMergedIntoTheClientProperties() {
        env.put(CLIENT_CONFIG_ENV, """
                bootstrap.servers=kafka:9092
                security.protocol=SASL_SSL
                ssl.truststore.type=PEM
                ssl.truststore.certificates=CA
                sasl.mechanism=OAUTHBEARER
                sasl.jaas.config=org.example.Jaas required;
                """);

        Properties props = build();

        assertEquals("SASL_SSL", props.getProperty(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG));
        assertEquals("PEM", props.getProperty(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG));
        assertEquals("CA", props.getProperty(SslConfigs.SSL_TRUSTSTORE_CERTIFICATES_CONFIG));
        assertEquals("OAUTHBEARER", props.getProperty(SaslConfigs.SASL_MECHANISM));
        assertEquals("org.example.Jaas required;", props.getProperty(SaslConfigs.SASL_JAAS_CONFIG));
        assertEquals("kafka:9092", props.getProperty(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG));
    }

    @Test
    void userApiTimeoutIsPassedThroughUnchanged() {
        env.put(CLIENT_CONFIG_ENV, """
                bootstrap.servers=kafka:9092
                default.api.timeout.ms=10000
                """);

        Properties props = build();

        assertEquals("10000", props.getProperty(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG));
    }

    @Test
    void poolSizeBelowOneIsRejected() {
        SovaConfig config = new SovaConfig(env::get);

        assertThrows(IllegalArgumentException.class, () -> KafkaAdminClient.createPool(config, 0));
    }

    @Test
    void everyClientOfAPoolGetsTheClientIdWithItsIndex() {
        env.put(CLIENT_CONFIG_ENV, """
                bootstrap.servers=localhost:9092
                client.id=sova
                """);

        List<Admin> admins = KafkaAdminClient.createPool(new SovaConfig(env::get), 3);
        try {
            assertEquals(List.of("sova-0", "sova-1", "sova-2"), admins.stream().map(KafkaAdminClientTest::clientId).toList());
        } finally {
            KafkaAdminClient.closeAll(admins, Duration.ZERO);
        }
    }

    @Test
    void aPoolOfOneKeepsTheClientIdAsItIs() {
        env.put(CLIENT_CONFIG_ENV, """
                bootstrap.servers=localhost:9092
                client.id=sova
                """);

        List<Admin> admins = KafkaAdminClient.createPool(new SovaConfig(env::get), 1);
        try {
            assertEquals(List.of("sova"), admins.stream().map(KafkaAdminClientTest::clientId).toList());
        } finally {
            KafkaAdminClient.closeAll(admins, Duration.ZERO);
        }
    }

    @Test
    void aPoolThatCannotBeCreatedThrowsTheClientError() {
        env.put(CLIENT_CONFIG_ENV, """
                bootstrap.servers=no-such-host.invalid:9092
                """);
        SovaConfig config = new SovaConfig(env::get);

        // The client resolves the bootstrap address when it is created; .invalid never resolves
        assertThrows(KafkaException.class, () -> KafkaAdminClient.createPool(config, 2));
    }

    @Test
    void closeAllClosesTheOtherClientsWhenOneFailsToClose() {
        List<String> closed = new ArrayList<>();
        List<Admin> admins = List.of(closingAdmin("first", closed), failingToClose(), closingAdmin("third", closed));

        KafkaAdminClient.closeAll(admins, Duration.ofSeconds(1));

        assertEquals(List.of("first", "third"), closed);
    }

    /** The client id, as the client reports it in the tags of its own metrics. */
    private static String clientId(Admin admin) {
        Set<String> ids = admin.metrics().keySet().stream()
                .map(name -> name.tags().get("client-id"))
                .filter(id -> id != null)
                .collect(Collectors.toSet());
        assertEquals(1, ids.size(), ids::toString);
        return ids.iterator().next();
    }

    private static Admin closingAdmin(String name, List<String> closed) {
        return (Admin) Proxy.newProxyInstance(Admin.class.getClassLoader(), new Class<?>[] {Admin.class},
            (proxy, method, args) -> {
                if ("close".equals(method.getName())) {
                    closed.add(name);
                }
                return null;
            });
    }

    private static Admin failingToClose() {
        return (Admin) Proxy.newProxyInstance(Admin.class.getClassLoader(), new Class<?>[] {Admin.class},
            (proxy, method, args) -> {
                throw new IllegalStateException("cannot close");
            });
    }
}
