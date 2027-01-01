package com.lyapunov.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.ParentCommand;
import picocli.CommandLine.Spec;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;

@Command(
    name = "lyapunov",
    mixinStandardHelpOptions = true,
    versionProvider = LyapunovVersionProvider.class,
    description = "Distributed event reliability command-line interface.",
    subcommands = {
        LyapunovCli.StatusCommand.class,
        LyapunovCli.DemoCommand.class,
        LyapunovCli.VerifyCommand.class,
        LyapunovCli.WorkersCommand.class,
        LyapunovCli.EventsCommand.class,
        LyapunovCli.ChaosCommand.class,
        LyapunovCli.ConsumerDeadLettersCommand.class,
        DupcheckCommand.class
    }
)
public final class LyapunovCli implements Runnable {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Option(
        names = "--api-url",
        scope = CommandLine.ScopeType.INHERIT,
        description = "LYAPUNOV API base URL."
    )
    private String apiUrl = System.getenv().getOrDefault(
        "LYAPUNOV_API_URL",
        "http://127.0.0.1:8081"
    );

    @Option(
        names = "--api-token",
        scope = CommandLine.ScopeType.INHERIT,
        description = "Bearer/API token for authenticated REST calls."
    )
    private String apiToken = System.getenv().getOrDefault(
        "LYAPUNOV_API_TOKEN",
        ""
    );

    public static void main(String[] args) {
        int exitCode = new CommandLine(new LyapunovCli()).execute(args);
        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }

    @Override
    public void run() {
        CommandLine.usage(this, System.out);
    }

    ApiClient client() {
        return new ApiClient(apiUrl, apiToken);
    }

    private static ApiClient client(CommandSpec spec) {
        return ((LyapunovCli) spec.root().userObject()).client();
    }

    @Command(
        name = "status",
        description = "Check API and database readiness."
    )
    static final class StatusCommand implements Callable<Integer> {

        @ParentCommand
        private LyapunovCli parent;

        @Override
        public Integer call() throws Exception {
            JsonNode response = parent.client().get("/health");
            System.out.println(JSON.writerWithDefaultPrettyPrinter()
                .writeValueAsString(response));

            return "UP".equals(response.path("status").asText()) ? 0 : 1;
        }
    }

    @Command(
        name = "demo",
        aliases = {"up"},
        mixinStandardHelpOptions = true,
        description = "Start the local playground stack (PostgreSQL, Kafka, API, worker, consumer), wait for health, and open the workbench."
    )
    static final class DemoCommand implements Callable<Integer> {

        private static final List<String> PLAYGROUND_SERVICES = List.of(
            "postgres", "kafka", "reliability-api", "worker", "consumer"
        );

        interface ProcessRunner {
            int run(List<String> command) throws Exception;
        }

        interface BrowserOpener {
            void open(String url) throws Exception;
        }

        static volatile ProcessRunner processRunner = DemoCommand::runProcessInherit;
        static volatile BrowserOpener browserOpener = DemoCommand::openBrowserSystem;

        @ParentCommand
        private LyapunovCli parent;

        @Option(
            names = "--compose-file",
            description = "Path to docker-compose.yml (default: checkout compose if found, otherwise the bundled playground compose)."
        )
        private String composeFile;

        @Option(
            names = "--no-open",
            description = "Do not open a browser after startup."
        )
        private boolean noOpen;

        @Option(
            names = "--skip-up",
            description = "Skip 'docker compose up'; only wait for health and open the workbench."
        )
        private boolean skipUp;

        @Option(
            names = "--timeout-seconds",
            description = "Seconds to wait for the API health endpoint (default: ${DEFAULT-VALUE})."
        )
        private int timeoutSeconds = 180;

        @Override
        public Integer call() throws Exception {
            if (timeoutSeconds <= 0) {
                System.err.println("demo: --timeout-seconds must be positive");
                return 2;
            }
            String baseUrl = parent.apiUrl == null ? "" : parent.apiUrl.trim();
            while (baseUrl.endsWith("/")) {
                baseUrl = baseUrl.substring(0, baseUrl.length() - 1);
            }
            if (baseUrl.isBlank()) {
                System.err.println("demo: API URL must not be blank");
                return 2;
            }

            Path resolvedCompose = null;
            if (!skipUp) {
                try {
                    resolvedCompose = resolveComposeFile(composeFile);
                } catch (IOException failure) {
                    System.err.println("demo: could not prepare compose file: "
                        + failure.getMessage());
                    return 1;
                }
                if (resolvedCompose == null) {
                    System.err.println(composeFile == null
                        ? "demo: bundled playground compose file is unavailable in this build; "
                            + "pass --compose-file or run from a LYAPUNOV checkout."
                        : "demo: compose file not found: " + composeFile);
                    return 1;
                }
                List<String> command = new ArrayList<>(List.of(
                    "docker", "compose", "-f", resolvedCompose.toString(), "up", "-d"
                ));
                command.addAll(PLAYGROUND_SERVICES);
                System.out.println("Starting LYAPUNOV playground with: "
                    + String.join(" ", command));
                int exitCode;
                try {
                    exitCode = processRunner.run(command);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    System.err.println("demo: interrupted while running docker compose");
                    return 1;
                } catch (Exception failure) {
                    System.err.println("demo: could not run docker compose "
                        + "(is Docker installed and running?): " + failure.getMessage());
                    return 1;
                }
                if (exitCode != 0) {
                    System.err.println("demo: docker compose up failed with exit code " + exitCode);
                    return 1;
                }
            }

            if (!waitForHealth(baseUrl)) {
                System.err.println("demo: Timed out after " + timeoutSeconds
                    + "s waiting for " + baseUrl + "/health");
                return 1;
            }

            String workbenchUrl = baseUrl + "/";
            System.out.println("LYAPUNOV playground ready: " + workbenchUrl);
            System.out.println("Click 'Local demo' in the workbench (or use your API token), "
                + "then create an event to watch it flow.");
            if (resolvedCompose != null) {
                System.out.println("Stop the playground with: docker compose -f "
                    + resolvedCompose + " down");
            }
            if (!noOpen) {
                try {
                    browserOpener.open(workbenchUrl);
                } catch (Exception failure) {
                    System.out.println("Could not open a browser automatically; open "
                        + workbenchUrl + " manually.");
                }
            }
            return 0;
        }

        private boolean waitForHealth(String baseUrl) throws Exception {
            HttpClient http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .build();
            long deadline = System.nanoTime()
                + Duration.ofSeconds(timeoutSeconds).toNanos();
            while (true) {
                try {
                    HttpResponse<String> response = http.send(
                        HttpRequest.newBuilder()
                            .uri(URI.create(baseUrl + "/health"))
                            .timeout(Duration.ofSeconds(5))
                            .GET()
                            .build(),
                        HttpResponse.BodyHandlers.ofString()
                    );
                    if (response.statusCode() == 200) {
                        return true;
                    }
                } catch (Exception notReady) {
                    // API still starting; keep polling until the deadline.
                }
                long remainingNanos = deadline - System.nanoTime();
                if (remainingNanos <= 0) {
                    return false;
                }
                Thread.sleep(Math.min(
                    1000L, Math.max(1L, remainingNanos / 1_000_000L)));
            }
        }

        static Path resolveComposeFile(String explicit) throws IOException {
            if (explicit != null && !explicit.isBlank()) {
                Path path = Path.of(explicit);
                return Files.isRegularFile(path) ? path.toAbsolutePath() : null;
            }
            Path dir = Path.of(System.getProperty("user.dir", ".")).toAbsolutePath();
            while (dir != null) {
                for (String name : List.of("docker-compose.yml", "docker-compose.yaml")) {
                    Path candidate = dir.resolve(name);
                    if (Files.isRegularFile(candidate)) {
                        return candidate;
                    }
                }
                dir = dir.getParent();
            }
            return bundledComposeFile();
        }

        private static Path bundledComposeFile() throws IOException {
            Path dir = Path.of(
                System.getProperty("user.home"), ".lyapunov", "demo");
            Path target = dir.resolve("docker-compose.yml");
            try (InputStream input = DemoCommand.class.getResourceAsStream(
                    "/demo/docker-compose.yml")) {
                if (input == null) {
                    return null;
                }
                Files.createDirectories(dir);
                Files.copy(input, target, StandardCopyOption.REPLACE_EXISTING);
            }
            return target;
        }

        private static int runProcessInherit(List<String> command) throws Exception {
            return new ProcessBuilder(command).inheritIO().start().waitFor();
        }

        private static void openBrowserSystem(String url) throws Exception {
            String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
            List<String> command;
            if (os.contains("win")) {
                command = List.of("rundll32", "url.dll,FileProtocolHandler", url);
            } else if (os.contains("mac")) {
                command = List.of("open", url);
            } else {
                command = List.of("xdg-open", url);
            }
            new ProcessBuilder(command).start();
        }
    }

    @Command(
        name = "verify",
        mixinStandardHelpOptions = true,
        description = "Run a shareable lyapunov-suite.yaml scenario suite against the API; exits non-zero unless the verdict is PASS."
    )
    static final class VerifyCommand implements Callable<Integer> {

        @ParentCommand
        private LyapunovCli parent;

        @Option(
            names = {"-f", "--file"},
            required = true,
            description = "Path to a lyapunov-suite.yaml file."
        )
        private String file;

        @Option(
            names = "--name",
            description = "Scenario name override (default: the suite name)."
        )
        private String name;

        @Override
        public Integer call() throws Exception {
            Path path = Path.of(file);
            if (!Files.isRegularFile(path)) {
                System.err.println("verify: suite file not found: " + file);
                return 2;
            }
            SuiteYaml.ParsedSuite suite;
            try {
                suite = SuiteYaml.parse(path);
            } catch (SuiteYaml.SuiteValidationException invalid) {
                System.err.println("verify: invalid suite: " + invalid.getMessage());
                return 2;
            } catch (IOException unreadable) {
                System.err.println(
                    "verify: could not read suite file: " + unreadable.getMessage());
                return 2;
            }

            ObjectNode body = JSON.createObjectNode();
            body.put("name", name == null || name.isBlank() ? suite.name() : name.trim());
            body.set("definition", suite.definition());
            JsonNode report;
            try {
                report = parent.client().post(
                    "/api/v1/workbench/scenarios/run", JSON.writeValueAsString(body));
            } catch (Exception failure) {
                System.err.println("verify: scenario run failed: " + failure.getMessage());
                return 1;
            }
            print(report);
            String verdict = report.path("verdict").asText("");
            System.out.println("verify: " + verdict);
            return "PASS".equals(verdict) ? 0 : 1;
        }
    }

    @Command(
        name = "workers",
        mixinStandardHelpOptions = true,
        description = "Inspect registered workers.",
        subcommands = {
            ListWorkersCommand.class
        }
    )
    static final class WorkersCommand implements Runnable {

        @ParentCommand
        private LyapunovCli parent;

        @Override
        public void run() {
            CommandLine.usage(this, System.out);
        }
    }

    @Command(
        name = "list",
        description = "List registered workers and their heartbeat status."
    )
    static final class ListWorkersCommand implements Callable<Integer> {

        @ParentCommand
        private WorkersCommand workers;

        @Override
        public Integer call() throws Exception {
            JsonNode response = workers.parent.client().get("/api/v1/workers");

            System.out.println(JSON.writerWithDefaultPrettyPrinter()
                .writeValueAsString(response));

            return 0;
        }
    }

    @Command(
        name = "events",
        mixinStandardHelpOptions = true,
        description = "Create and inspect outbox events.",
        subcommands = {
            DeadEventsCommand.class,
            CreateEventCommand.class
        }
    )
    static final class EventsCommand implements Runnable {

        @ParentCommand
        private LyapunovCli parent;

        @Override
        public void run() {
            CommandLine.usage(this, System.out);
        }
    }

    @Command(
        name = "dead",
        description = "List dead-letter events."
    )
    static final class DeadEventsCommand implements Callable<Integer> {

        @ParentCommand
        private EventsCommand events;

        @Option(
            names = "--limit",
            defaultValue = "50",
            description = "Maximum number of events (1-500)."
        )
        private int limit;

        @Option(
            names = "--offset",
            defaultValue = "0",
            description = "Pagination offset."
        )
        private int offset;

        @Override
        public Integer call() throws Exception {
            if (limit < 1 || limit > 500 || offset < 0) {
                throw new CommandLine.ParameterException(
                    new CommandLine(this),
                    "limit must be 1-500 and offset must not be negative"
                );
            }

            JsonNode response = events.parent.client().get(
                "/api/v1/events/dead?limit=" + limit + "&offset=" + offset
            );

            System.out.println(JSON.writerWithDefaultPrettyPrinter()
                .writeValueAsString(response));

            return 0;
        }
    }

    @Command(
        name = "create",
        description = "Create an event in the transactional outbox."
    )
    static final class CreateEventCommand implements Callable<Integer> {

        @ParentCommand
        private EventsCommand events;

        @Option(names = "--aggregate-type", required = true)
        private String aggregateType;

        @Option(names = "--aggregate-id", required = true)
        private String aggregateId;

        @Option(names = "--event-type", required = true)
        private String eventType;

        @Option(
            names = "--payload",
            required = true,
            description = "JSON payload."
        )
        private String payload;

        @Option(
            names = "--idempotency-key",
            description = "Retry-safe key; a random UUID is used when omitted."
        )
        private String idempotencyKey;

        @Option(
            names = "--event-id",
            description = "Optional caller-supplied event UUID."
        )
        private String eventId;

        @Override
        public Integer call() throws Exception {
            JsonNode payloadNode;

            try {
                payloadNode = JSON.readTree(payload);
            } catch (Exception exception) {
                throw new CommandLine.ParameterException(
                    new CommandLine(this),
                    "--payload must contain valid JSON"
                );
            }

            if (payloadNode == null || payloadNode.isNull()) {
                throw new CommandLine.ParameterException(
                    new CommandLine(this),
                    "--payload must not be null"
                );
            }

            var body = JSON.createObjectNode();
            body.put("aggregateType", aggregateType);
            body.put("aggregateId", aggregateId);
            body.put("eventType", eventType);
            body.set("payload", payloadNode);
            if (eventId != null) {
                body.put("eventId", eventId);
            }

            String key = idempotencyKey != null
                ? idempotencyKey
                : java.util.UUID.randomUUID().toString();

            JsonNode response = events.parent.client().post(
                "/api/v1/events",
                JSON.writeValueAsString(body),
                key
            );

            System.out.println(JSON.writerWithDefaultPrettyPrinter()
                .writeValueAsString(response));

            return 0;
        }
    }

    @Command(
        name = "chaos",
        description = "Arm, inspect or clear bounded chaos commands via the authenticated API.",
        subcommands = {
            LyapunovCli.ChaosArmCommand.class,
            LyapunovCli.ChaosStatusCommand.class,
            LyapunovCli.ChaosClearCommand.class
        }
    )
    static final class ChaosCommand implements Runnable {
        @Override
        public void run() {
            CommandLine.usage(this, System.out);
        }
    }

    @Command(name = "arm", description = "Arm a fault for a bounded duration.")
    static final class ChaosArmCommand implements Callable<Integer> {

        @Spec
        private CommandSpec spec;

        @Parameters(index = "0", description = "Fault name (for example BROKER_OUTAGE)")
        private String fault;

        @Parameters(index = "1", description = "Duration in milliseconds")
        private long durationMillis;

        @Option(names = "--by", description = "Requested-by identity (must match the API token)")
        private String requestedBy;

        @Override
        public Integer call() throws Exception {
            var body = JSON.createObjectNode();
            body.put("fault", fault);
            body.put("durationMillis", durationMillis);
            if (requestedBy != null) {
                body.put("requestedBy", requestedBy);
            }
            print(client(spec).post("/api/v1/chaos", JSON.writeValueAsString(body)));
            return 0;
        }
    }

    @Command(name = "status", description = "Show recent chaos commands.")
    static final class ChaosStatusCommand implements Callable<Integer> {

        @Spec
        private CommandSpec spec;

        @Option(names = "--limit", defaultValue = "10", description = "Page size (1-100)")
        private int limit;

        @Override
        public Integer call() throws Exception {
            print(client(spec).get("/api/v1/chaos?limit=" + limit));
            return 0;
        }
    }

    @Command(name = "clear", description = "Clear all active chaos commands.")
    static final class ChaosClearCommand implements Callable<Integer> {

        @Spec
        private CommandSpec spec;

        @Override
        public Integer call() throws Exception {
            print(client(spec).delete("/api/v1/chaos"));
            return 0;
        }
    }

    @Command(
        name = "consumer-dead-letters",
        description = "Inspect, replay or skip consumer dead letters via the authenticated API.",
        subcommands = {
            LyapunovCli.DlqListCommand.class,
            LyapunovCli.DlqShowCommand.class,
            LyapunovCli.DlqReplayCommand.class,
            LyapunovCli.DlqSkipCommand.class
        }
    )
    static final class ConsumerDeadLettersCommand implements Runnable {
        @Spec
        private CommandSpec spec;

        @Override
        public void run() {
            CommandLine.usage(this, System.out);
        }
    }

    @Command(name = "list", description = "List consumer dead letters, newest first.")
    static final class DlqListCommand implements Callable<Integer> {

        @Spec
        private CommandSpec spec;

        @Option(names = "--status", description = "OPEN, REPLAYED or SKIPPED")
        private String status;

        @Option(names = "--limit", defaultValue = "50", description = "Page size (1-500)")
        private int limit;

        @Option(names = "--offset", defaultValue = "0", description = "Zero-based offset")
        private int offset;

        @Override
        public Integer call() throws Exception {
            StringBuilder path = new StringBuilder("/api/v1/consumer-dead-letters?");
            if (status != null) {
                path.append("status=").append(URLEncoder.encode(status, StandardCharsets.UTF_8));
                path.append('&');
            }
            path.append("limit=").append(limit).append("&offset=").append(offset);
            print(client(spec).get(path.toString()));
            return 0;
        }
    }

    @Command(name = "show", description = "Show one consumer dead letter by ID.")
    static final class DlqShowCommand implements Callable<Integer> {

        @Spec
        private CommandSpec spec;

        @Parameters(index = "0", description = "Dead-letter row ID")
        private long id;

        @Override
        public Integer call() throws Exception {
            print(client(spec).get("/api/v1/consumer-dead-letters/" + id));
            return 0;
        }
    }

    @Command(name = "replay", description = "Republish an OPEN dead letter and mark REPLAYED.")
    static final class DlqReplayCommand implements Callable<Integer> {

        @Spec
        private CommandSpec spec;

        @Parameters(index = "0", description = "Dead-letter row ID")
        private long id;

        @Option(names = "--reason", required = true, description = "Reason for replay")
        private String reason;

        @Override
        public Integer call() throws Exception {
            var body = JSON.createObjectNode();
            body.put("reason", reason);
            print(client(spec).post(
                "/api/v1/consumer-dead-letters/" + id + "/replay",
                JSON.writeValueAsString(body)
            ));
            return 0;
        }
    }

    @Command(name = "skip", description = "Mark an OPEN dead letter SKIPPED.")
    static final class DlqSkipCommand implements Callable<Integer> {

        @Spec
        private CommandSpec spec;

        @Parameters(index = "0", description = "Dead-letter row ID")
        private long id;

        @Option(names = "--reason", required = true, description = "Reason for skipping")
        private String reason;

        @Override
        public Integer call() throws Exception {
            var body = JSON.createObjectNode();
            body.put("reason", reason);
            print(client(spec).post(
                "/api/v1/consumer-dead-letters/" + id + "/skip",
                JSON.writeValueAsString(body)
            ));
            return 0;
        }
    }

    private static void print(JsonNode response) throws Exception {
        System.out.println(JSON.writerWithDefaultPrettyPrinter()
            .writeValueAsString(response));
    }

    static final class ApiClient {

        private final URI baseUri;
        private final HttpClient httpClient;
        private final String token;

        ApiClient(String baseUrl, String token) {
            if (baseUrl == null || baseUrl.isBlank()) {
                throw new IllegalArgumentException(
                    "API URL must not be blank"
                );
            }

            String normalized = baseUrl.endsWith("/")
                ? baseUrl.substring(0, baseUrl.length() - 1)
                : baseUrl;

            this.baseUri = URI.create(normalized);
            this.token = token == null ? "" : token.trim();

            if (!"http".equalsIgnoreCase(baseUri.getScheme())
                && !"https".equalsIgnoreCase(baseUri.getScheme())) {
                throw new IllegalArgumentException(
                    "API URL must use HTTP or HTTPS"
                );
            }

            this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .build();
        }

        JsonNode get(String path) throws Exception {
            HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(baseUri.resolve(path))
                .timeout(Duration.ofSeconds(10))
                .header("Accept", "application/json");
            applyAuth(builder);
            return send(builder.GET().build());
        }

        JsonNode post(String path, String body, String idempotencyKey)
            throws Exception {
            HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(baseUri.resolve(path))
                .timeout(Duration.ofSeconds(10))
                .header("Accept", "application/json")
                .header("Content-Type", "application/json");
            applyAuth(builder);
            if (idempotencyKey != null && !idempotencyKey.isBlank()) {
                builder.header("Idempotency-Key", idempotencyKey);
            }
            return send(builder.POST(HttpRequest.BodyPublishers.ofString(body)).build());
        }

        JsonNode post(String path, String body) throws Exception {
            return post(path, body, null);
        }

        JsonNode delete(String path) throws Exception {
            HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(baseUri.resolve(path))
                .timeout(Duration.ofSeconds(10))
                .header("Accept", "application/json");
            applyAuth(builder);
            return send(builder.DELETE().build());
        }

        private void applyAuth(HttpRequest.Builder builder) {
            if (!token.isEmpty()) {
                builder.header("Authorization", "Bearer " + token);
            }
        }

        private JsonNode send(HttpRequest request) throws Exception {
            HttpResponse<String> response = httpClient.send(
                request,
                HttpResponse.BodyHandlers.ofString()
            );

            if (response.statusCode() < 200
                || response.statusCode() >= 300) {
                throw new IllegalStateException(
                    "API request failed with HTTP "
                        + response.statusCode() + ": "
                        + response.body()
                );
            }

            return JSON.readTree(response.body());
        }
    }
}