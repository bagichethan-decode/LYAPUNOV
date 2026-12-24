package com.lyapunov.kafka;

import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;

import java.util.Locale;
import java.util.Properties;

/**
 * Shared TLS/SASL configuration for all LYAPUNOV Kafka clients.
 *
 * <p>Security properties are opt-in through environment variables so the local
 * demo stack stays plaintext. In secured deployments set:
 *
 * <ul>
 *   <li>{@code KAFKA_SECURITY_PROTOCOL}: SSL, SASL_PLAINTEXT or SASL_SSL</li>
 *   <li>{@code KAFKA_SASL_MECHANISM}: SCRAM-SHA-512, SCRAM-SHA-256 or PLAIN</li>
 *   <li>{@code KAFKA_SASL_JAAS_CONFIG}: full JAAS module config (from a secret)</li>
 *   <li>{@code KAFKA_SSL_TRUSTSTORE_LOCATION} / {@code KAFKA_SSL_TRUSTSTORE_PASSWORD}</li>
 *   <li>optional mTLS: {@code KAFKA_SSL_KEYSTORE_LOCATION},
 *       {@code KAFKA_SSL_KEYSTORE_PASSWORD}, {@code KAFKA_SSL_KEY_PASSWORD}</li>
 * </ul>
 */
public final class KafkaClientConfig {

    private KafkaClientConfig() {
    }

    /** Applies configured TLS/SASL settings to a Kafka producer or consumer properties bag. */
    public static void applySecurity(Properties properties) {
        applySecurity(properties, System.getenv());
    }

    /** Testable overload accepting an explicit environment map. */
    static void applySecurity(Properties properties, java.util.Map<String, String> env) {
        String protocol = env(env, "KAFKA_SECURITY_PROTOCOL");
        if (protocol == null) {
            return;
        }
        String normalized = protocol.trim().toUpperCase(Locale.ROOT);
        if (!normalized.matches("PLAINTEXT|SSL|SASL_PLAINTEXT|SASL_SSL")) {
            throw new IllegalArgumentException(
                "Unsupported KAFKA_SECURITY_PROTOCOL: " + protocol
            );
        }
        properties.put("security.protocol", normalized);

        boolean sasl = normalized.startsWith("SASL_");
        String mechanism = env(env, "KAFKA_SASL_MECHANISM");
        String jaas = env(env, "KAFKA_SASL_JAAS_CONFIG");
        if (sasl) {
            if (mechanism == null || jaas == null) {
                throw new IllegalStateException(
                    "SASL Kafka protocol requires KAFKA_SASL_MECHANISM and "
                        + "KAFKA_SASL_JAAS_CONFIG"
                );
            }
            properties.put(SaslConfigs.SASL_MECHANISM, mechanism.trim().toUpperCase(Locale.ROOT));
            properties.put(SaslConfigs.SASL_JAAS_CONFIG, jaas);
        } else if (jaas != null) {
            throw new IllegalStateException(
                "KAFKA_SASL_JAAS_CONFIG is set but KAFKA_SECURITY_PROTOCOL does not use SASL"
            );
        }

        if (normalized.contains("SSL")) {
            required(properties, env, SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG,
                "KAFKA_SSL_TRUSTSTORE_LOCATION");
            required(properties, env, SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG,
                "KAFKA_SSL_TRUSTSTORE_PASSWORD");
            copy(properties, env, SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG,
                "KAFKA_SSL_KEYSTORE_LOCATION");
            copy(properties, env, SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG,
                "KAFKA_SSL_KEYSTORE_PASSWORD");
            copy(properties, env, SslConfigs.SSL_KEY_PASSWORD_CONFIG,
                "KAFKA_SSL_KEY_PASSWORD");
            copy(properties, env, SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG,
                "KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM");
        }
    }

    private static String env(java.util.Map<String, String> env, String name) {
        String value = env.get(name);
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static void required(
        Properties properties,
        java.util.Map<String, String> env,
        String key,
        String envName
    ) {
        String value = env(env, envName);
        if (value == null) {
            throw new IllegalStateException(
                envName + " is required for TLS Kafka clients"
            );
        }
        properties.put(key, value);
    }

    private static void copy(
        Properties properties,
        java.util.Map<String, String> env,
        String key,
        String envName
    ) {
        String value = env(env, envName);
        if (value != null) {
            properties.put(key, value);
        }
    }
}
