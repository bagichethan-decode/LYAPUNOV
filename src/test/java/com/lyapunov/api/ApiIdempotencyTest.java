package com.lyapunov.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.lyapunov.schema.SchemaBootstrap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class ApiIdempotencyTest {

    private static PostgreSQLContainer<?> postgres;
    private static HikariDataSource dataSource;
    private static ReliabilityApiServer api;
    private static HttpClient client;

    private static String baseUrl() {
        return "http://127.0.0.1:" + api.port();
    }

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
            ApiAuthPolicy.of(
                "write-token:tester:events:write,events:read",
                "bob-token:bob-tester:events:write,events:read"
            ));
        api.start();

        client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    }

    @AfterAll
    static void stopInfrastructure() {
        if (api != null) {
            api.close();
        }
        if (dataSource != null) {
            dataSource.close();
        }
        if (postgres != null) {
            postgres.stop();
        }
    }

    @BeforeEach
    void cleanDatabase() throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(
                "TRUNCATE TABLE api_idempotency_keys, outbox_events, event_history"
            );
        }
    }

    private HttpResponse<String> post(String key, String body) throws Exception {
        return postAs("write-token", key, body);
    }

    private HttpResponse<String> postAs(String token, String key, String body)
        throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
            .uri(URI.create(baseUrl() + "/api/v1/events"))
            .header("Authorization", "Bearer " + token)
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body));
        if (key != null) {
            builder.header("Idempotency-Key", key);
        }
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static final String BODY = """
        {
          "aggregateType": "ORDER",
          "aggregateId": "order-idem-1",
          "eventType": "ORDER_CREATED",
          "payload": {"orderId": "order-idem-1"}
        }
        """;

    private static final String DIFFERENT_BODY = """
        {
          "aggregateType": "ORDER",
          "aggregateId": "order-idem-1",
          "eventType": "ORDER_CREATED",
          "payload": {"orderId": "order-idem-2"}
        }
        """;

    private int outboxCount() throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                 "SELECT COUNT(*) FROM outbox_events"
             )) {
            assertTrue(rs.next());
            return rs.getInt(1);
        }
    }

    @Test
    void missingIdempotencyKeyIsRejected() throws Exception {
        HttpResponse<String> response = post(null, BODY);

        assertEquals(400, response.statusCode());
        assertTrue(response.body().contains("Idempotency-Key"));
        assertEquals(0, outboxCount());
    }

    @Test
    void retryWithSameKeyReplaysOriginalResponseWithoutDuplicate() throws Exception {
        String key = "retry-" + UUID.randomUUID();

        HttpResponse<String> first = post(key, BODY);
        assertEquals(201, first.statusCode());
        assertEquals("false",
            first.headers().firstValue("Idempotency-Replayed").orElse(""));

        // Equivalent JSON with different formatting and key order is the same request.
        String equivalent = """
            {"payload": {"orderId": "order-idem-1"},
             "eventType": "ORDER_CREATED",
             "aggregateId": "order-idem-1",
             "aggregateType": "ORDER"}
            """;
        HttpResponse<String> replay = post(key, equivalent);

        assertEquals(201, replay.statusCode());
        assertEquals(first.body(), replay.body());
        assertEquals("true",
            replay.headers().firstValue("Idempotency-Replayed").orElse(""));
        assertEquals(key,
            replay.headers().firstValue("Idempotency-Key").orElse(""));
        assertEquals(1, outboxCount());
    }

    @Test
    void reusingKeyWithDifferentBodyReturnsConflict() throws Exception {
        String key = "conflict-" + UUID.randomUUID();
        assertEquals(201, post(key, BODY).statusCode());

        HttpResponse<String> conflict = post(key, DIFFERENT_BODY);

        assertEquals(409, conflict.statusCode());
        assertTrue(conflict.body().contains("IDEMPOTENCY_CONFLICT"));
        assertEquals(1, outboxCount());
    }

    @Test
    void callerSuppliedEventIdIsHonoredAndDuplicatesConflict() throws Exception {
        UUID eventId = UUID.randomUUID();
        String body = """
            {
              "eventId": "%s",
              "aggregateType": "ORDER",
              "aggregateId": "order-id-1",
              "eventType": "ORDER_CREATED",
              "payload": {"ok": true}
            }
            """.formatted(eventId);

        HttpResponse<String> created = post("id-" + eventId, body);

        assertEquals(201, created.statusCode());
        assertEquals(eventId.toString(),
            new com.fasterxml.jackson.databind.ObjectMapper()
                .readTree(created.body()).path("id").asText());

        HttpResponse<String> duplicate = post("other-" + eventId, body);

        assertEquals(409, duplicate.statusCode());
        assertTrue(duplicate.body().contains("IDEMPOTENCY_CONFLICT"));
        assertEquals(1, outboxCount());
    }

    @Test
    void concurrentRetriesCreateExactlyOneEvent() throws Exception {
        String key = "concurrent-" + UUID.randomUUID();
        int attempts = 6;
        try (var executor = Executors.newFixedThreadPool(attempts)) {
            List<Callable<HttpResponse<String>>> calls = new ArrayList<>();
            for (int i = 0; i < attempts; i++) {
                calls.add(() -> post(key, BODY));
            }
            List<Future<HttpResponse<String>>> futures = executor.invokeAll(calls);
            List<String> bodies = new ArrayList<>();
            for (Future<HttpResponse<String>> future : futures) {
                HttpResponse<String> response = future.get();
                assertEquals(201, response.statusCode());
                bodies.add(response.body());
            }
            ObjectMapper json = new ObjectMapper();
            assertEquals(1, bodies.stream()
                .map(body -> {
                    try {
                        return json.readTree(body);
                    } catch (Exception failure) {
                        throw new IllegalStateException(failure);
                    }
                })
                .distinct().count());
        }
        assertEquals(1, outboxCount());
    }

    @Test
    void idempotencyKeysAreIsolatedBetweenPrincipals() throws Exception {
        String sharedKey = "shared-" + UUID.randomUUID();

        HttpResponse<String> aliceFirst = postAs("write-token", sharedKey, BODY);
        HttpResponse<String> bobFirst = postAs("bob-token", sharedKey, DIFFERENT_BODY);

        assertEquals(201, aliceFirst.statusCode());
        assertEquals("false",
            aliceFirst.headers().firstValue("Idempotency-Replayed").orElse(""));
        assertEquals(201, bobFirst.statusCode());
        assertEquals("false",
            bobFirst.headers().firstValue("Idempotency-Replayed").orElse(""));
        assertNotEquals(aliceFirst.body(), bobFirst.body());

        HttpResponse<String> aliceReplay = postAs("write-token", sharedKey, BODY);
        HttpResponse<String> bobReplay = postAs("bob-token", sharedKey, DIFFERENT_BODY);
        assertEquals(201, aliceReplay.statusCode());
        assertEquals(aliceFirst.body(), aliceReplay.body());
        assertEquals("true",
            aliceReplay.headers().firstValue("Idempotency-Replayed").orElse(""));
        assertEquals(201, bobReplay.statusCode());
        assertEquals(bobFirst.body(), bobReplay.body());
        assertEquals("true",
            bobReplay.headers().firstValue("Idempotency-Replayed").orElse(""));

        // A conflict for one principal must not poison the other principal's key.
        HttpResponse<String> aliceConflict =
            postAs("write-token", sharedKey, DIFFERENT_BODY);
        assertEquals(409, aliceConflict.statusCode());
        assertEquals(201, postAs("bob-token", sharedKey, DIFFERENT_BODY).statusCode());
        assertEquals(2, outboxCount());
    }

    @Test
    void concurrentIdenticalKeysFromDifferentPrincipalsCreateOneEventEach()
        throws Exception {
        String sharedKey = "concurrent-principals-" + UUID.randomUUID();
        try (var executor = Executors.newFixedThreadPool(4)) {
            List<Callable<HttpResponse<String>>> calls = List.of(
                () -> postAs("write-token", sharedKey, BODY),
                () -> postAs("write-token", sharedKey, BODY),
                () -> postAs("bob-token", sharedKey, BODY),
                () -> postAs("bob-token", sharedKey, BODY)
            );
            List<String> aliceBodies = new ArrayList<>();
            List<String> bobBodies = new ArrayList<>();
            for (int i = 0; i < calls.size(); i++) {
                HttpResponse<String> response = executor.submit(calls.get(i)).get();
                assertEquals(201, response.statusCode());
                (i < 2 ? aliceBodies : bobBodies).add(response.body());
            }
            assertEquals(1, aliceBodies.stream().distinct().count());
            assertEquals(1, bobBodies.stream().distinct().count());
            assertNotEquals(aliceBodies.get(0), bobBodies.get(0));
        }
        assertEquals(2, outboxCount());
    }
}
