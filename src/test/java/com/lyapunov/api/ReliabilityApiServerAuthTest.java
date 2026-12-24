package com.lyapunov.api;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

class ReliabilityApiServerAuthTest {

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
        config.setMaximumPoolSize(5);
        dataSource = new HikariDataSource(config);

        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(Files.readString(Path.of("docker", "init.sql")));
        }

        ApiAuthPolicy policy = ApiAuthPolicy.of(
            "write-token:writer:events:write,events:read,workers:read",
            "read-token:reader:events:read,workers:read",
            "ops-token:operator:chaos:control,dlq:operator,metrics:read"
        );
        api = new ReliabilityApiServer("127.0.0.1", 0, dataSource, policy);
        api.start();

        client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();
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

    private HttpResponse<String> send(
        String method, String path, String token, String body
    ) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
            .uri(URI.create(baseUrl() + path))
            .timeout(Duration.ofSeconds(10));
        if (token != null) {
            builder.header("Authorization", "Bearer " + token);
        }
        if (body != null) {
            builder.header("Content-Type", "application/json");
            builder.header("Idempotency-Key", java.util.UUID.randomUUID().toString());
            builder.method(method, HttpRequest.BodyPublishers.ofString(body));
        } else {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static final String EVENT_BODY = """
        {
          "aggregateType": "ORDER",
          "aggregateId": "order-auth-1",
          "eventType": "ORDER_CREATED",
          "payload": {"orderId": "order-auth-1"}
        }
        """;

    @Test
    void healthRemainsUnauthenticatedForProbes() throws Exception {
        HttpResponse<String> response = send("GET", "/health", null, null);

        assertEquals(200, response.statusCode());
        assertTrue(response.body().contains("\"status\":\"UP\""));
    }

    @Test
    void protectedEndpointRequiresToken() throws Exception {
        HttpResponse<String> response =
            send("POST", "/api/v1/events", null, EVENT_BODY);

        assertEquals(401, response.statusCode());
        assertEquals("UNAUTHORIZED", readError(response.body()));
        assertEquals("Bearer realm=\"LYAPUNOV\"",
            response.headers().firstValue("WWW-Authenticate").orElse(""));
    }

    @Test
    void invalidTokenIsRejected() throws Exception {
        HttpResponse<String> response =
            send("POST", "/api/v1/events", "bogus", EVENT_BODY);

        assertEquals(401, response.statusCode());
        assertEquals("UNAUTHORIZED", readError(response.body()));
    }

    @Test
    void readOnlyTokenCannotCreateEvents() throws Exception {
        HttpResponse<String> response =
            send("POST", "/api/v1/events", "read-token", EVENT_BODY);

        assertEquals(403, response.statusCode());
        assertEquals("FORBIDDEN", readError(response.body()));
    }

    @Test
    void writeTokenCanCreateAndReadEvents() throws Exception {
        HttpResponse<String> created =
            send("POST", "/api/v1/events", "write-token", EVENT_BODY);

        assertEquals(201, created.statusCode());
        assertTrue(created.body().contains("\"status\":\"PENDING\""));

        HttpResponse<String> dead =
            send("GET", "/api/v1/events/dead", "read-token", null);

        assertEquals(200, dead.statusCode());
    }

    @Test
    void workersEndpointRequiresScope() throws Exception {
        assertEquals(200, send("GET", "/api/v1/workers", "read-token", null).statusCode());
        assertEquals(403, send("GET", "/api/v1/workers", "ops-token", null).statusCode());
    }

    @Test
    void unknownApiEndpointReturnsNotFoundAfterAuthentication() throws Exception {
        HttpResponse<String> response =
            send("GET", "/api/v1/does-not-exist", "read-token", null);

        assertEquals(404, response.statusCode());
    }

    @Test
    void methodValidationHappensBeforeAuthorization() throws Exception {
        HttpResponse<String> response =
            send("GET", "/api/v1/events", null, null);

        assertEquals(405, response.statusCode());
        assertTrue(response.headers().firstValue("Allow").orElse("").contains("POST"));
    }

    private static String readError(String body) throws Exception {
        return new com.fasterxml.jackson.databind.ObjectMapper()
            .readTree(body).path("error").asText();
    }
}
