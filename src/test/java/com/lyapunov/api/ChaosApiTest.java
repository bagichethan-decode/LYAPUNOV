package com.lyapunov.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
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

class ChaosApiTest {

    private static final ObjectMapper JSON = new ObjectMapper();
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

        api = new ReliabilityApiServer("127.0.0.1", 0, dataSource,
            ApiAuthPolicy.of("ops-token:chaos-operator:chaos:control",
                             "reader-token:reader:events:read"));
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
            statement.execute("TRUNCATE TABLE chaos_commands");
        }
    }

    private HttpResponse<String> send(String method, String path, String token, String body)
        throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
            .uri(URI.create(baseUrl() + path))
            .timeout(Duration.ofSeconds(10));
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

    @Test
    void requiresChaosControlScope() throws Exception {
        assertEquals(401, send("GET", "/api/v1/chaos", null, null).statusCode());
        assertEquals(403, send("GET", "/api/v1/chaos", "reader-token", null).statusCode());
        assertEquals(403, send("POST", "/api/v1/chaos", "reader-token",
            "{\"fault\":\"BROKER_OUTAGE\",\"durationMillis\":1000}").statusCode());
        assertEquals(403, send("DELETE", "/api/v1/chaos", "reader-token", null).statusCode());
    }

    @Test
    void armListAndClearCommands() throws Exception {
        HttpResponse<String> armed = send("POST", "/api/v1/chaos", "ops-token",
            "{\"fault\":\"BROKER_OUTAGE\",\"durationMillis\":5000}");
        assertEquals(201, armed.statusCode());
        assertEquals("BROKER_OUTAGE", JSON.readTree(armed.body()).path("fault").asText());
        assertEquals("chaos-operator",
            JSON.readTree(armed.body()).path("requestedBy").asText());

        HttpResponse<String> listed = send("GET", "/api/v1/chaos?limit=5", "ops-token", null);
        assertEquals(200, listed.statusCode());
        assertEquals(1, JSON.readTree(listed.body()).path("count").asInt());

        HttpResponse<String> cleared = send("DELETE", "/api/v1/chaos", "ops-token", null);
        assertEquals(200, cleared.statusCode());
        assertEquals(1, JSON.readTree(cleared.body()).path("cleared").asInt());
    }

    @Test
    void rejectsInvalidFaultDurationAndImpersonation() throws Exception {
        assertEquals(400, send("POST", "/api/v1/chaos", "ops-token",
            "{\"fault\":\"NONE\",\"durationMillis\":100}").statusCode());
        assertEquals(400, send("POST", "/api/v1/chaos", "ops-token",
            "{\"fault\":\"BROKER_OUTAGE\",\"durationMillis\":0}").statusCode());
        assertEquals(400, send("POST", "/api/v1/chaos", "ops-token",
            "{\"fault\":\"BROKER_OUTAGE\",\"durationMillis\":99999999}").statusCode());
        assertEquals(400, send("POST", "/api/v1/chaos", "ops-token",
            "{\"fault\":\"BROKER_OUTAGE\",\"durationMillis\":1000,"
                + "\"requestedBy\":\"someone-else\"}").statusCode());
    }
}
