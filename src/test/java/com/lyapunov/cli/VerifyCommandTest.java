package com.lyapunov.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VerifyCommandTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir
    private Path tempDir;

    private record Result(int exitCode, String out, String err) {
    }

    private Result executeCaptured(String... args) {
        PrintStream originalOut = System.out;
        PrintStream originalErr = System.err;
        ByteArrayOutputStream cliOutBytes = new ByteArrayOutputStream();
        ByteArrayOutputStream cliErrBytes = new ByteArrayOutputStream();
        ByteArrayOutputStream sysOutBytes = new ByteArrayOutputStream();
        ByteArrayOutputStream sysErrBytes = new ByteArrayOutputStream();
        CommandLine commandLine = new CommandLine(new LyapunovCli());
        PrintWriter cliOut = new PrintWriter(cliOutBytes, true, StandardCharsets.UTF_8);
        PrintWriter cliErr = new PrintWriter(cliErrBytes, true, StandardCharsets.UTF_8);
        commandLine.setOut(cliOut);
        commandLine.setErr(cliErr);
        try {
            System.setOut(new PrintStream(sysOutBytes, true, StandardCharsets.UTF_8));
            System.setErr(new PrintStream(sysErrBytes, true, StandardCharsets.UTF_8));
            int exitCode = commandLine.execute(args);
            cliOut.flush();
            cliErr.flush();
            System.out.flush();
            System.err.flush();
            return new Result(
                exitCode,
                cliOutBytes.toString(StandardCharsets.UTF_8)
                    + sysOutBytes.toString(StandardCharsets.UTF_8),
                cliErrBytes.toString(StandardCharsets.UTF_8)
                    + sysErrBytes.toString(StandardCharsets.UTF_8)
            );
        } finally {
            System.setOut(originalOut);
            System.setErr(originalErr);
        }
    }

    private Path writeSuite(String content) throws Exception {
        Path file = tempDir.resolve("suite.yaml");
        Files.writeString(file, content, StandardCharsets.UTF_8);
        return file;
    }

    private static final String VALID_SUITE = """
        name: broker-timeout-smoke
        events:
          - aggregateType: ORDER
            aggregateId: order-1
            eventType: ORDER_CREATED
            payload: {"orderId": "order-1", "amount": 1250}
        faults:
          - fault: BROKER_OUTAGE
            durationMillis: 3000
        assertions:
          - no_missing_events
        waitTimeoutMillis: 20000
        """;

    @Test
    void verifyPostsSuiteDefinitionAndPassesOnPassVerdict() throws Exception {
        AtomicReference<String> requestBody = new AtomicReference<>();
        HttpServer server = startRunStub(requestBody,
            "{\"verdict\":\"PASS\",\"runId\":\"run-1\",\"scenarioName\":\"broker-timeout-smoke\"}");
        try {
            Path suite = writeSuite(VALID_SUITE);
            Result result = executeCaptured(
                "--api-url", baseUrl(server), "verify", "-f", suite.toString());

            assertEquals(0, result.exitCode(), result.err());
            JsonNode sent = JSON.readTree(requestBody.get());
            assertEquals("broker-timeout-smoke", sent.path("name").asText());
            assertEquals("BROKER_OUTAGE",
                sent.path("definition").path("faults").get(0).path("fault").asText());
            assertEquals(1, sent.path("definition").path("events").size());
            assertTrue(result.out().contains("PASS"), result.out());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void verifyExitsOneOnFailVerdict() throws Exception {
        AtomicReference<String> requestBody = new AtomicReference<>();
        HttpServer server = startRunStub(requestBody,
            "{\"verdict\":\"FAIL\",\"runId\":\"run-2\",\"scenarioName\":\"broker-timeout-smoke\"}");
        try {
            Path suite = writeSuite(VALID_SUITE);
            Result result = executeCaptured(
                "--api-url", baseUrl(server), "verify", "-f", suite.toString());

            assertEquals(1, result.exitCode(), result.err());
            assertTrue(result.out().contains("FAIL"), result.out());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void verifyRejectsMissingSuiteFileBeforeCallingApi() throws Exception {
        AtomicReference<String> requestBody = new AtomicReference<>();
        HttpServer server = startRunStub(requestBody, "{\"verdict\":\"PASS\"}");
        try {
            Path missing = tempDir.resolve("nope.yaml");
            Result result = executeCaptured(
                "--api-url", baseUrl(server), "verify", "-f", missing.toString());

            assertEquals(2, result.exitCode());
            assertTrue(result.err().contains("not found"), result.err());
            assertNull(requestBody.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void verifyRejectsInvalidSuiteBeforeCallingApi() throws Exception {
        AtomicReference<String> requestBody = new AtomicReference<>();
        HttpServer server = startRunStub(requestBody, "{\"verdict\":\"PASS\"}");
        try {
            Path suite = writeSuite(VALID_SUITE.replace("BROKER_OUTAGE", "KAFKA_LAG"));
            Result result = executeCaptured(
                "--api-url", baseUrl(server), "verify", "-f", suite.toString());

            assertEquals(2, result.exitCode());
            assertTrue(result.err().contains("KAFKA_LAG"), result.err());
            assertNull(requestBody.get());
        } finally {
            server.stop(0);
        }
    }

    private HttpServer startRunStub(AtomicReference<String> requestBody,
                                    String responseBody) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/workbench/scenarios/run", exchange -> {
            requestBody.set(new String(
                exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] body = responseBody.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        return server;
    }

    private String baseUrl(HttpServer server) {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }
}
