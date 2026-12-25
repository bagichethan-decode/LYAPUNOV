package com.lyapunov.api;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.lyapunov.inbox.JdbcInboxProcessor;
import com.lyapunov.inbox.JdbcKafkaInboxWork;
import com.lyapunov.schema.SchemaBootstrap;
import com.lyapunov.worker.JdbcOutboxStore;
import com.lyapunov.worker.KafkaEventPublisher;
import com.lyapunov.worker.OutboxRelayWorker;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class CorrelationTracingTest {

    private static PostgreSQLContainer<?> postgres;
    private static HikariDataSource dataSource;
    private static ReliabilityApiServer api;
    private static HttpClient client;

    @BeforeAll
    static void startInfrastructure() throws Exception {
        postgres = new PostgreSQLContainer<>("postgres:16-alpine");
        postgres.start();

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(postgres.getJdbcUrl());
        config.setUsername(postgres.getUsername());
        config.setPassword(postgres.getPassword());
        config.setMaximumPoolSize(10);
        dataSource = new HikariDataSource(config);
        SchemaBootstrap.apply(dataSource);

        api = new ReliabilityApiServer("127.0.0.1", 0, dataSource,
            ApiAuthPolicy.of("write-token:tester:events:write,events:read"));
        api.start();

        client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    }

    @AfterAll
    static void stopInfrastructure() {
        if (api != null) api.close();
        if (dataSource != null) dataSource.close();
        if (postgres != null) postgres.stop();
    }

    @BeforeEach
    void cleanDatabase() throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(
                "TRUNCATE TABLE api_idempotency_keys, outbox_events, event_history, "
                    + "consumer_inbox, consumer_dead_letters, consumer_processed_events"
            );
        }
    }

    private HttpResponse<String> post(String key, String correlationHeader, String body)
        throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
            .uri(URI.create("http://127.0.0.1:" + api.port() + "/api/v1/events"))
            .header("Authorization", "Bearer write-token")
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body));
        if (key != null) builder.header("Idempotency-Key", key);
        if (correlationHeader != null) builder.header("X-Correlation-Id", correlationHeader);
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static final String BODY = """
        {
          "aggregateType": "ORDER",
          "aggregateId": "order-trace-1",
          "eventType": "ORDER_CREATED",
          "payload": {"orderId": "order-trace-1"}
        }
        """;

    private String singleValue(String sql) throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(sql)) {
            assertTrue(result.next(), "Expected row for: " + sql);
            return result.getString(1);
        }
    }

    @Test
    void correlationPropagatesFromHttpThroughKafkaToProjections() throws Exception {
        String correlation = "order-trace-1:span-001";
        HttpResponse<String> response = post("corr-" + UUID.randomUUID(), correlation, BODY);

        assertEquals(201, response.statusCode());
        assertEquals(correlation, response.headers().firstValue("X-Correlation-Id").orElse(null));
        assertEquals(correlation, singleValue(
            "SELECT correlation_id FROM outbox_events"
        ));
        assertEquals(correlation, singleValue(
            "SELECT correlation_id FROM event_history"
        ));

        MockProducer<String, String> producer = new MockProducer<>(
            true, new StringSerializer(), new StringSerializer()
        );
        OutboxRelayWorker worker = new OutboxRelayWorker(
            new JdbcOutboxStore(new com.lyapunov.repository.OutboxRepository(dataSource)),
            new KafkaEventPublisher(producer, "lyapunov.events"),
            "correlation-worker",
            10,
            3,
            Duration.ofSeconds(30),
            Duration.ofSeconds(1)
        );
        assertEquals(1, worker.runOneCycle());

        assertEquals(1, producer.history().size());
        ProducerRecord<String, String> published = producer.history().get(0);
        Header header = published.headers().lastHeader("lyapunov-correlation-id");
        assertNotNull(header, "Kafka record must carry lyapunov-correlation-id");
        assertEquals(correlation, new String(header.value(), StandardCharsets.UTF_8));

        ConsumerRecord<String, String> consumed = new ConsumerRecord<>(
            published.topic(), published.partition() == null ? 0 : published.partition(), 0L,
            published.key(), published.value()
        );
        for (Header publishedHeader : published.headers()) {
            consumed.headers().add(publishedHeader);
        }

        String eventId = singleValue("SELECT id::text FROM outbox_events");
        new JdbcInboxProcessor(dataSource).process(
            "correlation-consumer",
            UUID.fromString(eventId),
            "ORDER_CREATED",
            correlation,
            connection -> new JdbcKafkaInboxWork("correlation-consumer")
                .execute(connection, consumed)
        );

        assertEquals(correlation, singleValue(
            "SELECT correlation_id FROM consumer_inbox"
        ));
        assertEquals(correlation, singleValue(
            "SELECT correlation_id FROM consumer_processed_events"
        ));
    }

    @Test
    void missingOrInvalidCorrelationHeaderIsGeneratedAndEchoed() throws Exception {
        HttpResponse<String> generated = post("corr-" + UUID.randomUUID(), null, BODY);
        assertEquals(201, generated.statusCode());
        String generatedId = generated.headers().firstValue("X-Correlation-Id").orElse(null);
        assertNotNull(generatedId);
        assertEquals(UUID.fromString(generatedId).toString(), generatedId);
        assertEquals(generatedId, singleValue("SELECT correlation_id FROM outbox_events"));

        HttpResponse<String> sanitized = post("corr-" + UUID.randomUUID(), "bad header!", BODY);
        assertEquals(201, sanitized.statusCode());
        String replacementId = sanitized.headers().firstValue("X-Correlation-Id").orElse(null);
        assertNotNull(replacementId);
        assertNotEquals("bad header!", replacementId);
        assertEquals(UUID.fromString(replacementId).toString(), replacementId);
    }

    @Test
    void correlationIsEchoedOnUnauthorizedResponses() throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create("http://127.0.0.1:" + api.port() + "/api/v1/events"))
            .header("X-Correlation-Id", "auth-failure-001")
            .header("Idempotency-Key", "corr-auth-" + UUID.randomUUID())
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(BODY))
            .build();

        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

        assertEquals(401, response.statusCode());
        assertEquals("auth-failure-001",
            response.headers().firstValue("X-Correlation-Id").orElse(null));
    }
}
