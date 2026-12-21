package com.lyapunov.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lyapunov.chaos.ChaosCli;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.ParentCommand;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.Callable;

@Command(
    name = "lyapunov",
    mixinStandardHelpOptions = true,
    versionProvider = LyapunovVersionProvider.class,
    description = "Distributed event reliability command-line interface.",
    subcommands = {
        LyapunovCli.StatusCommand.class,
        LyapunovCli.WorkersCommand.class,
        LyapunovCli.EventsCommand.class,
        ChaosCli.class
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

    private ApiClient client() {
        return new ApiClient(apiUrl);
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

            JsonNode response = events.parent.client().post(
                "/api/v1/events",
                JSON.writeValueAsString(body)
            );

            System.out.println(JSON.writerWithDefaultPrettyPrinter()
                .writeValueAsString(response));

            return 0;
        }
    }

    static final class ApiClient {

        private final URI baseUri;
        private final HttpClient httpClient;

        ApiClient(String baseUrl) {
            if (baseUrl == null || baseUrl.isBlank()) {
                throw new IllegalArgumentException(
                    "API URL must not be blank"
                );
            }

            String normalized = baseUrl.endsWith("/")
                ? baseUrl.substring(0, baseUrl.length() - 1)
                : baseUrl;

            this.baseUri = URI.create(normalized);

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
            HttpRequest request = HttpRequest.newBuilder()
                .uri(baseUri.resolve(path))
                .timeout(Duration.ofSeconds(10))
                .header("Accept", "application/json")
                .GET()
                .build();

            return send(request);
        }

        JsonNode post(String path, String body) throws Exception {
            HttpRequest request = HttpRequest.newBuilder()
                .uri(baseUri.resolve(path))
                .timeout(Duration.ofSeconds(10))
                .header("Accept", "application/json")
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();

            return send(request);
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