package com.lyapunov.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.lyapunov.cli.LyapunovVersionProvider;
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
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end tests for the workbench API, including principal isolation,
 * event inspection, collections, declarative scenarios and CORS.
 */
class WorkbenchApiTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static PostgreSQLContainer<?> postgres;
    private static HikariDataSource dataSource;
    private static ReliabilityApiServer api;
    private static HttpClient client;
    private static String baseUrl;

    @BeforeAll
    static void startInfrastructure() throws Exception {
        postgres = new PostgreSQLContainer<>("postgres:16-alpine");
        postgres.start();

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(postgres.getJdbcUrl());
        config.setUsername(postgres.getUsername());
        config.setPassword(postgres.getPassword());
        config.setMaximumPoolSize(6);
        dataSource = new HikariDataSource(config);
        SchemaBootstrap.apply(dataSource);

        api = new ReliabilityApiServer("127.0.0.1", 0, dataSource, ApiAuthPolicy.of(
            "alice-token:alice:events:write,events:read,workers:read,"
                + "chaos:control,dlq:operator,metrics:read",
            "bob-token:bob:events:write,events:read"
        ));
        api.start();
        baseUrl = "http://127.0.0.1:" + api.port();
        client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    }

    @AfterAll
    static void stopInfrastructure() {
        if (api != null) api.close();
        if (dataSource != null) dataSource.close();
        if (postgres != null) postgres.stop();
    }

    @BeforeEach
    void cleanDatabase() throws Exception {
        try (Connection conn = dataSource.getConnection();
             Statement statement = conn.createStatement()) {
            statement.execute("""
                TRUNCATE TABLE workbench_scenario_runs, workbench_scenarios,
                    workbench_collections, api_idempotency_keys, event_history,
                    consumer_processed_events, consumer_inbox,
                    consumer_dead_letters, chaos_commands,
                    worker_heartbeats, outbox_events
                """);
        }
    }

    private HttpResponse<String> request(
        String method, String path, String token, String body
    ) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
            .uri(URI.create(baseUrl + path))
            .header("Authorization", "Bearer " + token)
            .header("X-Correlation-Id", "workbench-test-trace");
        if (body != null) {
            builder.header("Content-Type", "application/json")
                .method(method, HttpRequest.BodyPublishers.ofString(body));
        } else {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path, String token) throws Exception {
        return request("GET", path, token, null);
    }

    private HttpResponse<String> post(String path, String token, String body)
        throws Exception {
        return request("POST", path, token, body);
    }

    @Test
    void dashboardAndOpenApiRequireAuthenticationAndReturnCorsHeaders()
        throws Exception {
        assertEquals(401, get("/api/v1/workbench/dashboard", "bad-token").statusCode());

        HttpRequest preflight = HttpRequest.newBuilder()
            .uri(URI.create(baseUrl + "/api/v1/workbench/dashboard"))
            .header("Origin", "http://localhost:5173")
            .method("OPTIONS", HttpRequest.BodyPublishers.noBody())
            .build();
        HttpResponse<String> options = client.send(
            preflight, HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(204, options.statusCode());
        assertEquals("http://localhost:5173",
            options.headers().firstValue("Access-Control-Allow-Origin").orElse(""));

        HttpResponse<String> dashboard = get(
            "/api/v1/workbench/dashboard", "alice-token"
        );
        assertEquals(200, dashboard.statusCode());
        assertEquals("workbench-test-trace",
            dashboard.headers().firstValue("X-Correlation-Id").orElse(""));
        JsonNode body = JSON.readTree(dashboard.body());
        assertEquals(0, body.path("queue").path("pending").asInt());
        assertTrue(body.has("recentEvents"));

        HttpResponse<String> openApi = get(
            "/api/v1/workbench/openapi.json", "alice-token"
        );
        assertEquals(200, openApi.statusCode());
        JsonNode openApiBody = JSON.readTree(openApi.body());
        assertEquals("3.0.3", openApiBody.path("openapi").asText());
        assertEquals(
            LyapunovVersionProvider.version(),
            openApiBody.path("info").path("version").asText(),
            "OpenAPI info.version must track the Maven-filtered build version"
        );
    }

    @Test
    void eventInspectorShowsLifecycleGuaranteeAndDiagnosis() throws Exception {
        String createBody = """
            {
              "aggregateType": "PAYMENT",
              "aggregateId": "payment-1001",
              "eventType": "PAYMENT_INITIATED",
              "payload": {"amount": 1250, "currency": "INR"}
            }
            """;
        HttpRequest create = HttpRequest.newBuilder()
            .uri(URI.create(baseUrl + "/api/v1/events"))
            .header("Authorization", "Bearer alice-token")
            .header("Content-Type", "application/json")
            .header("Idempotency-Key", "inspector-" + UUID.randomUUID())
            .header("X-Correlation-Id", "payment-trace-1001")
            .POST(HttpRequest.BodyPublishers.ofString(createBody))
            .build();
        HttpResponse<String> created = client.send(
            create, HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(201, created.statusCode());
        String eventId = JSON.readTree(created.body()).path("id").asText();

        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try (PreparedStatement statement = conn.prepareStatement("""
                INSERT INTO consumer_inbox
                    (consumer_name, event_id, event_type, processed_at, correlation_id)
                VALUES ('payment-consumer', ?::uuid, 'PAYMENT_INITIATED',
                        clock_timestamp(), 'payment-trace-1001')
                """)) {
                statement.setString(1, eventId);
                statement.executeUpdate();
            }
            try (PreparedStatement statement = conn.prepareStatement("""
                INSERT INTO consumer_processed_events
                    (consumer_name, event_id, event_type, aggregate_type,
                     aggregate_id, sequence_number, correlation_id)
                VALUES ('payment-consumer', ?::uuid, 'PAYMENT_INITIATED',
                        'PAYMENT', 'payment-1001', 1, 'payment-trace-1001')
                """)) {
                statement.setString(1, eventId);
                statement.executeUpdate();
            }
            conn.commit();
        }

        HttpResponse<String> response = get(
            "/api/v1/workbench/events/" + eventId, "alice-token"
        );
        assertEquals(200, response.statusCode());
        JsonNode report = JSON.readTree(response.body());
        assertEquals("PAYMENT_INITIATED",
            report.path("event").path("eventType").asText());
        assertEquals(1250,
            report.path("event").path("payload").path("amount").asInt());
        assertEquals("AT_LEAST_ONCE",
            report.path("deliveryGuarantee").path("deliveryModel").asText());
        assertEquals(1,
            report.path("deliveryGuarantee").path("businessEffectCount").asInt());
        assertEquals(0,
            report.path("deliveryGuarantee").path("duplicateBusinessEffects").asInt());
        assertTrue(report.path("deliveryGuarantee")
            .path("inboxDeduplicationObserved").asBoolean());
        assertEquals(1, report.path("correlatedEvents").size());
        assertTrue(report.path("timeline").size() >= 6);

        boolean outboxStage = false;
        boolean projectionStage = false;
        for (JsonNode stage : report.path("timeline")) {
            if ("OUTBOX_PERSISTED".equals(stage.path("stage").asText())
                && stage.path("reached").asBoolean()) outboxStage = true;
            if ("BUSINESS_PROJECTION_UPDATED".equals(stage.path("stage").asText())
                && stage.path("reached").asBoolean()) projectionStage = true;
        }
        assertTrue(outboxStage);
        assertTrue(projectionStage);

        HttpResponse<String> filtered = get(
            "/api/v1/workbench/events?correlationId=payment-trace-1001",
            "alice-token"
        );
        assertEquals(200, filtered.statusCode());
        assertEquals(1, JSON.readTree(filtered.body()).path("count").asInt());
        assertEquals(404, get(
            "/api/v1/workbench/events/" + UUID.randomUUID(), "alice-token"
        ).statusCode());
    }

    @Test
    void collectionsAreCrudAndIsolatedPerPrincipal() throws Exception {
        String body = """
            {
              "name": "Payment Service",
              "description": "Core payment events",
              "events": [{
                "aggregateType": "PAYMENT",
                "aggregateId": "payment-1001",
                "eventType": "PAYMENT_INITIATED",
                "payload": {"amount": 1250}
              }]
            }
            """;
        HttpResponse<String> created = post(
            "/api/v1/workbench/collections", "alice-token", body
        );
        assertEquals(201, created.statusCode());
        String id = JSON.readTree(created.body()).path("id").asText();

        assertEquals(1, JSON.readTree(get(
            "/api/v1/workbench/collections", "alice-token"
        ).body()).path("count").asInt());
        assertEquals(0, JSON.readTree(get(
            "/api/v1/workbench/collections", "bob-token"
        ).body()).path("count").asInt());
        assertEquals(404, get(
            "/api/v1/workbench/collections/" + id, "bob-token"
        ).statusCode(), "Another principal must not see this collection");
        assertEquals(404, request("DELETE",
            "/api/v1/workbench/collections/" + id, "bob-token", null
        ).statusCode());

        String updated = body.replace("Core payment events", "Updated description");
        HttpResponse<String> put = request(
            "PUT", "/api/v1/workbench/collections/" + id, "alice-token", updated
        );
        assertEquals(200, put.statusCode());
        assertEquals("Updated description",
            JSON.readTree(put.body()).path("description").asText());

        assertEquals(200, request("DELETE",
            "/api/v1/workbench/collections/" + id, "alice-token", null
        ).statusCode());
        assertEquals(0, JSON.readTree(get(
            "/api/v1/workbench/collections", "alice-token"
        ).body()).path("count").asInt());
    }

    @Test
    void scenarioRunPersistsEvidenceAndEnforcesChaosAuthorization()
        throws Exception {
        String definition = """
            {
              "events": [{
                "aggregateType": "ORDER",
                "aggregateId": "order-1001",
                "eventType": "ORDER_CREATED",
                "payload": {"items": 2}
              }],
              "assertions": [
                "no_missing_events",
                "no_duplicate_database_effects",
                "no_dead_letters",
                "aggregate_sequence_preserved",
                "max_recovery_ms:10000"
              ],
              "waitTimeoutMillis": 2000
            }
            """;
        String saveBody = "{\"name\":\"Happy Path Order\","
            + "\"description\":\"One order event\",\"definition\":" + definition + "}";
        HttpResponse<String> saved = post(
            "/api/v1/workbench/scenarios", "alice-token", saveBody
        );
        assertEquals(201, saved.statusCode());
        String scenarioId = JSON.readTree(saved.body()).path("id").asText();
        assertEquals(0, JSON.readTree(get(
            "/api/v1/workbench/scenarios", "bob-token"
        ).body()).path("count").asInt());

        Thread pipeline = fakePipeline(true);
        HttpResponse<String> run = post(
            "/api/v1/workbench/scenarios/run", "alice-token",
            "{\"scenarioId\":\"" + scenarioId + "\"}"
        );
        pipeline.join();
        assertEquals(200, run.statusCode());
        JsonNode report = JSON.readTree(run.body());
        assertEquals("PASS", report.path("verdict").asText());
        assertEquals("Happy Path Order", report.path("scenarioName").asText());
        assertEquals(5, report.path("assertions").size());
        assertEquals(1, report.path("metrics").path("enqueuedCount").asInt());
        assertTrue(report.path("runId").asText().matches(
            "[0-9a-f-]{36}"
        ));
        try (Connection conn = dataSource.getConnection();
             Statement statement = conn.createStatement();
             var result = statement.executeQuery("SELECT COUNT(*) FROM outbox_events")) {
            assertTrue(result.next());
            assertEquals(1, result.getInt(1));
        }

        String runId = report.path("runId").asText();
        assertEquals(200, get(
            "/api/v1/workbench/scenarios/runs/" + runId, "alice-token"
        ).statusCode());
        assertEquals(404, get(
            "/api/v1/workbench/scenarios/runs/" + runId, "bob-token"
        ).statusCode(), "Another principal must not see this run report");
        assertEquals(1, JSON.readTree(get(
            "/api/v1/workbench/scenarios/runs", "alice-token"
        ).body()).path("count").asInt());

        String faultDefinition = """
            {
              "events": [{
                "aggregateType": "ORDER",
                "aggregateId": "order-1002",
                "eventType": "ORDER_CREATED",
                "payload": {"items": 1}
              }],
              "faults": [{"fault": "WORKER_CRASH", "durationMillis": 100}]
            }
            """;
        assertEquals(403, post(
            "/api/v1/workbench/scenarios/run", "bob-token",
            "{\"name\":\"Crash\",\"definition\":" + faultDefinition + "}"
        ).statusCode());
        assertEquals(200, post(
            "/api/v1/workbench/scenarios/run", "alice-token",
            "{\"name\":\"Crash\",\"definition\":" + faultDefinition + "}"
        ).statusCode());
        // Faults are cleared after a scenario run.
        assertTrue(JSON.readTree(get(
            "/api/v1/workbench/dashboard", "alice-token"
        ).body()).path("activeChaos").path("fault").isNull());
    }

    /** Stands in for the relay, and optionally the consumer, for 1.5 seconds. */
    private Thread fakePipeline(boolean consume) {
        Thread thread = new Thread(() -> {
            long deadline = System.nanoTime() + Duration.ofMillis(1500).toNanos();
            while (System.nanoTime() < deadline) {
                try (Connection conn = dataSource.getConnection();
                     Statement statement = conn.createStatement()) {
                    statement.executeUpdate("UPDATE outbox_events SET status = 'PUBLISHED'");
                    if (consume) {
                        statement.executeUpdate("""
                            INSERT INTO consumer_processed_events
                                (consumer_name, event_id, event_type)
                            SELECT 'lyapunov-consumer', id, event_type FROM outbox_events
                            ON CONFLICT DO NOTHING
                            """);
                    }
                    Thread.sleep(50);
                } catch (Exception failure) {
                    throw new IllegalStateException(failure);
                }
            }
        });
        thread.start();
        return thread;
    }

    @Test
    void scenarioFailsWhenNoConsumerProcessesTheEvent() throws Exception {
        String body = """
            {
              "name": "Consumer down",
              "definition": {
                "events": [{
                  "aggregateType": "ORDER",
                  "aggregateId": "consumer-down-1",
                  "eventType": "ORDER_CREATED",
                  "payload": {"ok": true}
                }],
                "assertions": ["no_missing_events", "no_duplicate_database_effects"],
                "waitTimeoutMillis": 1000
              }
            }
            """;
        // Healthy relay, stopped consumer: publish, never process.
        Thread pipeline = fakePipeline(false);
        HttpResponse<String> run = post(
            "/api/v1/workbench/scenarios/run", "alice-token", body
        );
        pipeline.join();

        JsonNode report = JSON.readTree(run.body());
        assertEquals(1, report.path("metrics").path("publishedCount").asInt());
        assertEquals("FAIL", report.path("verdict").asText());
        for (JsonNode assertion : report.path("assertions")) {
            assertFalse(assertion.path("passed").asBoolean(), assertion.toString());
        }
    }

    @Test
    void staticWorkbenchUiIsServedWithSecurityHeaders() throws Exception {
        HttpResponse<String> index = client.send(
            HttpRequest.newBuilder().uri(URI.create(baseUrl + "/")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, index.statusCode());
        assertTrue(index.body().contains("LYAPUNOV"));
        assertTrue(index.headers().firstValue("Content-Security-Policy").isPresent());
        assertTrue(index.headers().firstValue("X-Content-Type-Options").orElse("")
            .equals("nosniff"));

        String assetPath = java.util.regex.Pattern
            .compile("src=\"/(assets/[^\"]+\\.js)\"")
            .matcher(index.body())
            .results()
            .map(match -> match.group(1))
            .findFirst()
            .orElseThrow();
        HttpResponse<String> asset = client.send(
            HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/" + assetPath))
                .GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertEquals(200, asset.statusCode());
        assertTrue(asset.headers().firstValue("Content-Type").orElse("")
            .startsWith("application/javascript"));
    }

    @Test
    void staticUiRejectsPathTraversal() throws Exception {
        HttpResponse<String> traversal = client.send(
            HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/%2e%2e/pom.xml"))
                .GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertTrue(traversal.statusCode() == 400
            || traversal.statusCode() == 404
            || traversal.statusCode() == 503);
    }
}
