package com.lyapunov.kafka;

import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class KafkaClientConfigTest {

    @Test
    void noSecurityEnvLeavesPropertiesUntouched() {
        Properties properties = new Properties();
        KafkaClientConfig.applySecurity(properties, Map.of());
        assertTrue(properties.isEmpty());
    }

    @Test
    void saslSslConfiguresMechanismJaasAndTruststore() {
        Properties properties = new Properties();
        Map<String, String> env = Map.of(
            "KAFKA_SECURITY_PROTOCOL", "SASL_SSL",
            "KAFKA_SASL_MECHANISM", "SCRAM-SHA-512",
            "KAFKA_SASL_JAAS_CONFIG",
                "org.apache.kafka.common.security.scram.ScramLoginModule required "
                    + "username=\"lyapunov\" password=\"secret\";",
            "KAFKA_SSL_TRUSTSTORE_LOCATION", "/etc/ssl/kafka/truststore.p12",
            "KAFKA_SSL_TRUSTSTORE_PASSWORD", "trustpass",
            "KAFKA_SSL_KEYSTORE_LOCATION", "/etc/ssl/kafka/keystore.p12",
            "KAFKA_SSL_KEYSTORE_PASSWORD", "keypass",
            "KAFKA_SSL_KEY_PASSWORD", "keypass"
        );

        KafkaClientConfig.applySecurity(properties, env);

        assertEquals("SASL_SSL", properties.getProperty("security.protocol"));
        assertEquals("SCRAM-SHA-512", properties.getProperty(SaslConfigs.SASL_MECHANISM));
        assertTrue(properties.getProperty(SaslConfigs.SASL_JAAS_CONFIG).contains("ScramLoginModule"));
        assertEquals("/etc/ssl/kafka/truststore.p12",
            properties.getProperty(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG));
        assertEquals("trustpass",
            properties.getProperty(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG));
        assertEquals("/etc/ssl/kafka/keystore.p12",
            properties.getProperty(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG));
    }

    @Test
    void saslWithoutCredentialsFailsClosed() {
        assertThrows(IllegalStateException.class, () -> KafkaClientConfig.applySecurity(
            new Properties(), Map.of("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
        ));
    }

    @Test
    void tlsWithoutTruststoreFailsClosed() {
        assertThrows(IllegalStateException.class, () -> KafkaClientConfig.applySecurity(
            new Properties(), Map.of("KAFKA_SECURITY_PROTOCOL", "SSL")
        ));
    }

    @Test
    void rejectsUnknownProtocolAndMismatchedJaas() {
        assertThrows(IllegalArgumentException.class, () -> KafkaClientConfig.applySecurity(
            new Properties(), Map.of("KAFKA_SECURITY_PROTOCOL", "BOGUS")
        ));
        assertThrows(IllegalStateException.class, () -> KafkaClientConfig.applySecurity(
            new Properties(), Map.of(
                "KAFKA_SECURITY_PROTOCOL", "PLAINTEXT",
                "KAFKA_SASL_JAAS_CONFIG", "something"
            )
        ));
    }
}
