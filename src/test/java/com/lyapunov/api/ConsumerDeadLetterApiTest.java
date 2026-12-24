package com.lyapunov.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.lyapunov.inbox.JdbcInboxProcessor;
import com.lyapunov.model.ConsumerDeadLetter;
import com.lyapunov.repository.ConsumerDeadLetterRepository;
import com.lyapunov.schema.SchemaBootstrap;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ConsumerDeadLetterApiTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final PostgreSQLContainer<?> POSTGRES =
        new PostgreSQLContainer<>("postgres:16-alpine");
    private static final KafkaContainer KAFKA =
        new KafkaContainer(DockerImageName.parse("apache/kafka:3.7.0"));

    private static DataSource dataSource;
    private static KafkaProducer<String, String> producer;
    private static ReliabilityApiServer api;
    private static HttpClient client;
    private static String topic;

    private static String baseUrl() {
        return "http://127.0.0.1:" + api.port();
    }

    @BeforeAll
    static void startInfrastructure() throws Exception {
        POSTGRES.start();
        KAFKA.start();

        PGSimpleDataSource source = new PGSimpleDataSource();
        source.setURL(POSTGRES.getJdbcUrl());
        source.setUser(POSTGRES.getUsername());
        source.setPassword(POSTGRES.getPassword());
        dataSource = source;
        SchemaBootstrap.apply(dataSource);

        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        producer = new KafkaProducer<>(properties);

        topic = "api-dlq-" + UUID.randomUUID();
        Properties adminProperties = new Properties();
        adminProperties.put("bootstrap.servers", KAFKA.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(adminProperties)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                .all().get(30, TimeUnit.SECONDS);
        }

        api = new ReliabilityApiServer("127.0.0.1", 0, dataSource,
            ApiAuthPolicy.of("ops-token:operator-jane:dlq:operator,chaos:control",
                             "reader-token:reader:events:read"),
            () -> producer);
        api.start();

        client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    }

    @AfterAll
    static void stopInfrastructure() {
        if (api != null) api.close();
        if (producer != null) producer.close();
        KAFKA.stop();
        POSTGRES.stop();
    }

    @BeforeEach
    void cleanDatabase() throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("TRUNCATE TABLE consumer_dead_letters, consumer_inbox, "
                + "consumer_processed_events");
        }
    }

    private HttpResponse<String> send(String method, String path, String token, String body)
        throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
            .uri(URI.create(baseUrl() + path))
            .timeout(Duration.ofSeconds(20));
        if (token != null) {
            builder.header("Authorization", "Bearer " + token);
        }
        if (body != null) {
            builder.header("Content-Type", "application/json");
            builder.method(method, HttpRequest.BodyPublishers.ofString(body));
        } else {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static long nextOffset = 10L;

    private long recordDeadLetter(String consumerName, UUID eventId) throws Exception {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
            topic, 0, nextOffset++, "key-" + eventId,
            "{\"orderId\":\"" + eventId + "\"}"
        );
        record.headers().add(new RecordHeader("lyapunov-event-id",
            eventId.toString().getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("lyapunov-event-type",
            "ORDER_CREATED".getBytes(StandardCharsets.UTF_8)));
        new JdbcInboxProcessor(dataSource).recordFailedAttempt(
            consumerName, record, new IllegalStateException("boom")
        );
        return new ConsumerDeadLetterRepository(dataSource)
            .list(ConsumerDeadLetter.Status.OPEN, 10, 0).get(0).id();
    }

    @Test
    void requiresOperatorScopeOnList() throws Exception {
        assertEquals(401, send("GET", "/api/v1/consumer-dead-letters", null, null).statusCode());
        assertEquals(403, send("GET", "/api/v1/consumer-dead-letters", "reader-token", null)
            .statusCode());
        assertEquals(200, send("GET", "/api/v1/consumer-dead-letters", "ops-token", null)
            .statusCode());
    }

    @Test
    void listShowReplayAndSkipWorkThroughAuthenticatedApi() throws Exception {
        long replayId = recordDeadLetter("consumer-a", UUID.randomUUID());
        long skipId = recordDeadLetter("consumer-a", UUID.randomUUID());

        HttpResponse<String> listed = send("GET",
            "/api/v1/consumer-dead-letters?status=OPEN&limit=10", "ops-token", null);
        assertEquals(200, listed.statusCode());
        assertEquals(2, JSON.readTree(listed.body()).path("count").asInt());

        HttpResponse<String> shown = send("GET",
            "/api/v1/consumer-dead-letters/" + replayId, "ops-token", null);
        assertEquals(200, shown.statusCode());
        assertEquals(replayId, JSON.readTree(shown.body()).path("id").asLong());
        assertEquals("OPEN", JSON.readTree(shown.body()).path("status").asText());

        HttpResponse<String> replayed = send("POST",
            "/api/v1/consumer-dead-letters/" + replayId + "/replay", "ops-token",
            "{\"reason\":\"fix deployed\"}");
        assertEquals(200, replayed.statusCode());
        assertEquals("REPLAYED", JSON.readTree(replayed.body()).path("action").asText());
        assertEquals("operator-jane", JSON.readTree(replayed.body()).path("operator").asText());

        // A second replay of the same resolved row is a conflict.
        HttpResponse<String> conflict = send("POST",
            "/api/v1/consumer-dead-letters/" + replayId + "/replay", "ops-token",
            "{\"reason\":\"again\"}");
        assertEquals(409, conflict.statusCode());

        HttpResponse<String> skipped = send("POST",
            "/api/v1/consumer-dead-letters/" + skipId + "/skip", "ops-token",
            "{\"reason\":\"known bad payload\"}");
        assertEquals(200, skipped.statusCode());
        assertEquals("SKIPPED", JSON.readTree(skipped.body()).path("status").asText());
        assertEquals("operator-jane",
            JSON.readTree(skipped.body()).path("resolutionOperator").asText());

        HttpResponse<String> open = send("GET",
            "/api/v1/consumer-dead-letters?status=OPEN", "ops-token", null);
        assertEquals(0, JSON.readTree(open.body()).path("count").asInt());
    }

    @Test
    void missingRowAndInvalidStatusReturnErrors() throws Exception {
        assertEquals(404, send("GET",
            "/api/v1/consumer-dead-letters/999999", "ops-token", null).statusCode());
        assertEquals(400, send("GET",
            "/api/v1/consumer-dead-letters?status=NOPE", "ops-token", null).statusCode());
        assertEquals(405, send("DELETE",
            "/api/v1/consumer-dead-letters/123", "ops-token", null).statusCode());
    }
}
