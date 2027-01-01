package com.lyapunov.cli;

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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DemoCommandTest {

    @TempDir
    private Path tempRoot;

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

    private Result executeCliOutput(String... args) {
        ByteArrayOutputStream cliOutBytes = new ByteArrayOutputStream();
        ByteArrayOutputStream cliErrBytes = new ByteArrayOutputStream();
        CommandLine commandLine = new CommandLine(new LyapunovCli());
        PrintWriter cliOut = new PrintWriter(cliOutBytes, true, StandardCharsets.UTF_8);
        PrintWriter cliErr = new PrintWriter(cliErrBytes, true, StandardCharsets.UTF_8);
        commandLine.setOut(cliOut);
        commandLine.setErr(cliErr);
        int exitCode = commandLine.execute(args);
        cliOut.flush();
        cliErr.flush();
        return new Result(
            exitCode,
            cliOutBytes.toString(StandardCharsets.UTF_8),
            cliErrBytes.toString(StandardCharsets.UTF_8)
        );
    }

    private HttpServer startHealthStub(int status) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/health", exchange -> {
            byte[] body = "{\"status\":\"UP\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        return server;
    }

    private String baseUrl(HttpServer server) {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @Test
    void demoAppearsInRootHelp() {
        Result result = executeCliOutput("--help");

        assertEquals(0, result.exitCode());
        assertTrue(result.out().contains("demo"), result.out());
    }

    @Test
    void demoHelpListsPlaygroundOptions() {
        Result result = executeCliOutput("demo", "--help");

        assertEquals(0, result.exitCode());
        assertTrue(result.out().contains("--no-open"), result.out());
        assertTrue(result.out().contains("--compose-file"), result.out());
        assertTrue(result.out().contains("--skip-up"), result.out());
    }

    @Test
    void demoSkipUpWaitsForHealthAndOpensBrowser() throws Exception {
        HttpServer server = startHealthStub(200);
        List<List<String>> commands = new ArrayList<>();
        AtomicReference<String> opened = new AtomicReference<>();
        var originalRunner = LyapunovCli.DemoCommand.processRunner;
        var originalOpener = LyapunovCli.DemoCommand.browserOpener;
        try {
            LyapunovCli.DemoCommand.processRunner = command -> {
                commands.add(List.copyOf(command));
                return 0;
            };
            LyapunovCli.DemoCommand.browserOpener = opened::set;

            Result result = executeCaptured(
                "--api-url", baseUrl(server), "demo", "--skip-up"
            );

            assertEquals(0, result.exitCode(), result.err());
            assertTrue(commands.isEmpty(), "skip-up must not run docker compose: " + commands);
            assertEquals(baseUrl(server) + "/", opened.get());
            assertTrue(result.out().contains("playground ready"), result.out());
            assertTrue(result.out().contains(baseUrl(server)), result.out());
        } finally {
            LyapunovCli.DemoCommand.processRunner = originalRunner;
            LyapunovCli.DemoCommand.browserOpener = originalOpener;
            server.stop(0);
        }
    }

    @Test
    void demoRunsComposeUpWithPlaygroundServices() throws Exception {
        HttpServer server = startHealthStub(200);
        Path composeFile = Files.createTempFile("lyapunov-demo", ".yml");
        List<List<String>> commands = new ArrayList<>();
        AtomicReference<String> opened = new AtomicReference<>();
        var originalRunner = LyapunovCli.DemoCommand.processRunner;
        var originalOpener = LyapunovCli.DemoCommand.browserOpener;
        try {
            LyapunovCli.DemoCommand.processRunner = command -> {
                commands.add(List.copyOf(command));
                return 0;
            };
            LyapunovCli.DemoCommand.browserOpener = opened::set;

            Result result = executeCaptured(
                "--api-url", baseUrl(server),
                "demo", "--compose-file", composeFile.toString(), "--no-open"
            );

            assertEquals(0, result.exitCode(), result.err());
            assertEquals(1, commands.size());
            List<String> command = commands.get(0);
            assertEquals(List.of("docker", "compose", "-f", composeFile.toString(), "up", "-d"),
                command.subList(0, 6));
            assertTrue(command.containsAll(
                List.of("postgres", "kafka", "reliability-api", "worker", "consumer")));
            assertEquals(null, opened.get(), "--no-open must not open a browser");
        } finally {
            LyapunovCli.DemoCommand.processRunner = originalRunner;
            LyapunovCli.DemoCommand.browserOpener = originalOpener;
            server.stop(0);
            Files.deleteIfExists(composeFile);
        }
    }

    @Test
    void demoFailsWhenComposeUpFails() throws Exception {
        Path composeFile = Files.createTempFile("lyapunov-demo", ".yml");
        var originalRunner = LyapunovCli.DemoCommand.processRunner;
        try {
            LyapunovCli.DemoCommand.processRunner = command -> 7;

            Result result = executeCaptured(
                "demo", "--compose-file", composeFile.toString(), "--no-open"
            );

            assertNotEquals(0, result.exitCode());
            assertTrue(result.err().contains("docker compose"), result.err());
        } finally {
            LyapunovCli.DemoCommand.processRunner = originalRunner;
            Files.deleteIfExists(composeFile);
        }
    }

    @Test
    void demoTimesOutWhenHealthNeverReady() throws Exception {
        HttpServer server = startHealthStub(503);
        var originalOpener = LyapunovCli.DemoCommand.browserOpener;
        try {
            LyapunovCli.DemoCommand.browserOpener = url -> {
                throw new AssertionError("browser must not open on timeout");
            };

            Result result = executeCaptured(
                "--api-url", baseUrl(server),
                "demo", "--skip-up", "--no-open", "--timeout-seconds", "1"
            );

            assertEquals(1, result.exitCode());
            assertTrue(result.err().contains("Timed out"), result.err());
        } finally {
            LyapunovCli.DemoCommand.browserOpener = originalOpener;
            server.stop(0);
        }
    }

    @Test
    void demoFallsBackToBundledComposeOutsideCheckout() throws Exception {
        HttpServer server = startHealthStub(200);
        Path emptyWorkDir = Files.createDirectories(tempRoot.resolve("empty"));
        Path fakeHome = Files.createDirectories(tempRoot.resolve("home"));
        List<List<String>> commands = new ArrayList<>();
        String originalUserDir = System.getProperty("user.dir");
        String originalUserHome = System.getProperty("user.home");
        var originalRunner = LyapunovCli.DemoCommand.processRunner;
        var originalOpener = LyapunovCli.DemoCommand.browserOpener;
        try {
            System.setProperty("user.dir", emptyWorkDir.toString());
            System.setProperty("user.home", fakeHome.toString());
            LyapunovCli.DemoCommand.processRunner = command -> {
                commands.add(List.copyOf(command));
                return 0;
            };
            LyapunovCli.DemoCommand.browserOpener = url -> {
                throw new AssertionError("browser must not open with --no-open");
            };

            Result result = executeCaptured(
                "--api-url", baseUrl(server), "demo", "--no-open"
            );

            assertEquals(0, result.exitCode(), result.err());
            assertEquals(1, commands.size());
            Path expected = fakeHome.resolve(".lyapunov/demo/docker-compose.yml")
                .toAbsolutePath();
            assertEquals(expected.toString(), commands.get(0).get(3));
            assertTrue(Files.isRegularFile(expected));
            String bundled = Files.readString(expected, StandardCharsets.UTF_8);
            assertTrue(bundled.contains("ghcr.io/bagichethan-decode/lyapunov:"), bundled);
            assertFalse(bundled.contains("build:"), bundled);
        } finally {
            System.setProperty("user.dir", originalUserDir);
            System.setProperty("user.home", originalUserHome);
            LyapunovCli.DemoCommand.processRunner = originalRunner;
            LyapunovCli.DemoCommand.browserOpener = originalOpener;
            server.stop(0);
        }
    }

    @Test
    void demoRejectsNonPositiveTimeout() {
        Result result = executeCaptured(
            "demo", "--skip-up", "--no-open", "--timeout-seconds", "0"
        );

        assertEquals(2, result.exitCode());
        assertTrue(result.err().contains("--timeout-seconds"), result.err());
    }
}
