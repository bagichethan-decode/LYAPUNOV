package com.lyapunov.cli;

import org.junit.jupiter.api.Test;
import picocli.CommandLine;

import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class LyapunovCliTest {

    private CommandLine commandLine(ByteArrayOutputStream output,
                                    ByteArrayOutputStream errors) {
        CommandLine commandLine = new CommandLine(new LyapunovCli());
        commandLine.setOut(new PrintWriter(output, true, StandardCharsets.UTF_8));
        commandLine.setErr(new PrintWriter(errors, true, StandardCharsets.UTF_8));
        return commandLine;
    }

    @Test
    void rootHelpIsAvailable() {
        var output = new ByteArrayOutputStream();
        var errors = new ByteArrayOutputStream();

        int exitCode = commandLine(output, errors).execute("--help");

        assertEquals(0, exitCode);
        assertTrue(output.toString(StandardCharsets.UTF_8).contains("lyapunov"));
        assertTrue(output.toString(StandardCharsets.UTF_8).contains("status"));
        assertTrue(errors.toString(StandardCharsets.UTF_8).isEmpty());
    }

    @Test
    void versionIsAvailable() {
        var output = new ByteArrayOutputStream();
        var errors = new ByteArrayOutputStream();

        int exitCode = commandLine(output, errors).execute("--version");

        assertEquals(0, exitCode);
        String expected = LyapunovVersionProvider.version();
        assertTrue(
            output.toString(StandardCharsets.UTF_8).contains("LYAPUNOV " + expected),
            "CLI version must match lyapunov-version.properties (" + expected + ")"
        );
    }

    @Test
    void eventsHelpListsAvailableCommands() {
        var output = new ByteArrayOutputStream();
        var errors = new ByteArrayOutputStream();

        int exitCode = commandLine(output, errors).execute("events", "--help");

        assertEquals(0, exitCode);
        assertTrue(output.toString(StandardCharsets.UTF_8).contains("dead"));
        assertTrue(output.toString(StandardCharsets.UTF_8).contains("create"));
    }

    @Test
    void createRequiresAllEventFields() {
        var output = new ByteArrayOutputStream();
        var errors = new ByteArrayOutputStream();

        int exitCode = commandLine(output, errors)
            .execute("events", "create");

        assertNotEquals(0, exitCode);
        assertTrue(errors.toString(StandardCharsets.UTF_8)
            .contains("--aggregate-type"));
    }

    @Test
    void deadEventsRejectInvalidLimit() {
        var output = new ByteArrayOutputStream();
        var errors = new ByteArrayOutputStream();

        int exitCode = commandLine(output, errors)
            .execute("events", "dead", "--limit", "501");

        assertEquals(2, exitCode);
        assertTrue(errors.toString(StandardCharsets.UTF_8).isEmpty());
    }

    private String executeWithCapturedStdout(String... args) {
        PrintStream original = System.out;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();

        try {
            System.setOut(new PrintStream(captured, true, StandardCharsets.UTF_8));
            int exitCode = commandLine(
                new ByteArrayOutputStream(),
                new ByteArrayOutputStream()
            ).execute(args);

            assertEquals(0, exitCode);
            return captured.toString(StandardCharsets.UTF_8);
        } finally {
            System.setOut(original);
        }
    }

    @Test
    void statusCommandCallsHealthEndpoint() throws Exception {
        HttpServer server = HttpServer.create(
            new InetSocketAddress("127.0.0.1", 0), 0
        );

        server.createContext("/health", exchange -> {
            byte[] body = """
                {"service":"LYAPUNOV","status":"UP","database":"UP"}
                """.getBytes(StandardCharsets.UTF_8);

            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });

        server.start();

        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort();

            String output = executeWithCapturedStdout(
                "--api-url", url, "status"
            );

            assertTrue(output.contains("\"status\""));
            assertTrue(output.contains("UP"));
            assertTrue(output.contains("database"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void deadEventsCommandCallsApiEndpoint() throws Exception {
        HttpServer server = HttpServer.create(
            new InetSocketAddress("127.0.0.1", 0), 0
        );

        AtomicReference<String> requestedPath = new AtomicReference<>();

        server.createContext("/api/v1/events/dead", exchange -> {
            requestedPath.set(exchange.getRequestURI().toString());

            byte[] body = """
                {"limit":50,"offset":0,"count":0,"events":[]}
                """.getBytes(StandardCharsets.UTF_8);

            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });

        server.start();

        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort();

            String output = executeWithCapturedStdout(
                "--api-url", url, "events", "dead"
            );

            assertTrue(output.contains("\"events\""));
            assertTrue(output.contains("\"count\""));
            assertTrue(requestedPath.get().contains("limit=50"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void createEventCommandSendsJsonToApi() throws Exception {
        HttpServer server = HttpServer.create(
            new InetSocketAddress("127.0.0.1", 0), 0
        );

        AtomicReference<String> receivedBody = new AtomicReference<>();
        AtomicReference<String> receivedMethod = new AtomicReference<>();
        AtomicReference<String> receivedAuth = new AtomicReference<>();
        AtomicReference<String> receivedKey = new AtomicReference<>();

        server.createContext("/api/v1/events", exchange -> {
            receivedMethod.set(exchange.getRequestMethod());
            receivedAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
            receivedKey.set(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
            receivedBody.set(new String(
                exchange.getRequestBody().readAllBytes(),
                StandardCharsets.UTF_8
            ));

            byte[] body = """
                {
                  "id":"event-123",
                  "aggregateType":"ORDER",
                  "aggregateId":"order-1001",
                  "eventType":"ORDER_CREATED",
                  "status":"PENDING"
                }
                """.getBytes(StandardCharsets.UTF_8);

            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(201, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });

        server.start();

        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort();

            String output = executeWithCapturedStdout(
                "--api-url", url,
                "--api-token", "test-token",
                "events", "create",
                "--aggregate-type", "ORDER",
                "--aggregate-id", "order-1001",
                "--event-type", "ORDER_CREATED",
                "--idempotency-key", "key-42",
                "--event-id", "11111111-1111-1111-1111-111111111111",
                "--payload", "{\"orderId\":\"order-1001\",\"amount\":1250}"
            );

            assertEquals("POST", receivedMethod.get());
            assertEquals("Bearer test-token", receivedAuth.get());
            assertEquals("key-42", receivedKey.get());
            assertTrue(receivedBody.get().contains(
                "\"eventId\":\"11111111-1111-1111-1111-111111111111\""));
            assertTrue(receivedBody.get().contains("\"aggregateType\":\"ORDER\""));
            assertTrue(receivedBody.get().contains("\"ORDER_CREATED\""));
            assertTrue(receivedBody.get().contains("\"amount\":1250"));
            assertTrue(output.contains("PENDING"));
            assertTrue(output.contains("event-123"));
        } finally {
            server.stop(0);
        }
    }
    @Test
    void workersListCommandCallsApiEndpoint() throws Exception {
        HttpServer server = HttpServer.create(
            new InetSocketAddress("127.0.0.1", 0), 0
        );

        AtomicReference<String> requestedPath = new AtomicReference<>();

        server.createContext("/api/v1/workers", exchange -> {
            requestedPath.set(exchange.getRequestURI().toString());

            byte[] body = """
                {
                  "count": 1,
                  "workers": [
                    {
                      "workerId": "relay-1",
                      "status": "RUNNING",
                      "publishedCount": 25,
                      "failedCount": 0
                    }
                  ]
                }
                """.getBytes(StandardCharsets.UTF_8);

            exchange.getResponseHeaders().set(
                "Content-Type", "application/json"
            );
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });

        server.start();

        try {
            String url = "http://127.0.0.1:" +
                server.getAddress().getPort();

            String output = executeWithCapturedStdout(
                "--api-url", url, "workers", "list"
            );

            assertEquals("/api/v1/workers", requestedPath.get());
            assertTrue(output.contains("\"workers\""));
            assertTrue(output.contains("\"count\""));
            assertTrue(output.contains("relay-1"));
            assertTrue(output.contains("RUNNING"));
            assertTrue(output.contains("publishedCount"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void consumerDeadLettersCommandsCallAuthenticatedApi() throws Exception {
        HttpServer server = HttpServer.create(
            new InetSocketAddress("127.0.0.1", 0), 0
        );
        java.util.List<String> calls = new java.util.ArrayList<>();

        server.createContext("/api/v1/consumer-dead-letters", exchange -> {
            calls.add(exchange.getRequestMethod() + " "
                + exchange.getRequestURI().toString() + " "
                + exchange.getRequestHeaders().getFirst("Authorization"));
            byte[] body = "{\"id\":7,\"status\":\"OPEN\"}"
                .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();

        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort();
            String listed = executeWithCapturedStdout(
                "--api-url", url, "--api-token", "ops-token",
                "consumer-dead-letters", "list", "--status", "OPEN",
                "--limit", "10", "--offset", "0"
            );
            String shown = executeWithCapturedStdout(
                "--api-url", url, "--api-token", "ops-token",
                "consumer-dead-letters", "show", "7"
            );
            executeWithCapturedStdout(
                "--api-url", url, "--api-token", "ops-token",
                "consumer-dead-letters", "skip", "7", "--reason", "bad payload"
            );

            assertTrue(listed.contains("\"status\""));
            assertTrue(listed.contains("OPEN"));
            assertTrue(shown.contains("\"id\""));
            assertTrue(shown.contains("7"));
            assertEquals(3, calls.size());
            assertEquals("GET /api/v1/consumer-dead-letters?status=OPEN&limit=10&offset=0 Bearer ops-token",
                calls.get(0));
            assertEquals("GET /api/v1/consumer-dead-letters/7 Bearer ops-token",
                calls.get(1));
            assertEquals("POST /api/v1/consumer-dead-letters/7/skip Bearer ops-token",
                calls.get(2));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void chaosCommandsCallAuthenticatedApi() throws Exception {
        HttpServer server = HttpServer.create(
            new InetSocketAddress("127.0.0.1", 0), 0
        );
        java.util.List<String> calls = new java.util.ArrayList<>();

        server.createContext("/api/v1/chaos", exchange -> {
            calls.add(exchange.getRequestMethod() + " "
                + exchange.getRequestHeaders().getFirst("Authorization"));
            byte[] body = "{\"cleared\":1}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();

        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort();
            executeWithCapturedStdout(
                "--api-url", url, "--api-token", "ops-token",
                "chaos", "arm", "BROKER_OUTAGE", "5000"
            );
            executeWithCapturedStdout(
                "--api-url", url, "--api-token", "ops-token",
                "chaos", "status", "--limit", "5"
            );
            String cleared = executeWithCapturedStdout(
                "--api-url", url, "--api-token", "ops-token",
                "chaos", "clear"
            );

            assertTrue(cleared.contains("\"cleared\""));
            assertTrue(cleared.contains("1"));
            assertEquals(java.util.List.of(
                "POST Bearer ops-token",
                "GET Bearer ops-token",
                "DELETE Bearer ops-token"
            ), calls);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void dupcheckHelpListsRequiredOptions() {
        var output = new ByteArrayOutputStream();
        var errors = new ByteArrayOutputStream();

        int exitCode = commandLine(output, errors).execute("dupcheck", "--help");

        assertEquals(0, exitCode);
        String help = output.toString(StandardCharsets.UTF_8);
        assertTrue(help.contains("--topic"));
        assertTrue(help.contains("--partition"));
        assertTrue(help.contains("--offset"));
        assertTrue(help.contains("--group"));
        assertTrue(help.contains("--jdbc-url"));
        assertTrue(help.contains("--query"));
        assertTrue(help.contains("--password-env"));
        assertTrue(errors.toString(StandardCharsets.UTF_8).isEmpty());
    }

    @Test
    void dupcheckRefusesNonLocalBootstrapServers() {
        var output = new ByteArrayOutputStream();
        var errors = new ByteArrayOutputStream();

        int exitCode = commandLine(output, errors).execute(
            "dupcheck",
            "--bootstrap-servers", "kafka:29092",
            "--topic", "lyapunov.events",
            "--partition", "0",
            "--offset", "0",
            "--group", "lyapunov-consumer",
            "--jdbc-url", "jdbc:postgresql://localhost:5432/lyapunov",
            "--db-user", "lyapunov",
            "--query", "SELECT 1"
        );

        assertEquals(2, exitCode);
        assertTrue(errors.toString(StandardCharsets.UTF_8).contains("localhost"));
    }
}

