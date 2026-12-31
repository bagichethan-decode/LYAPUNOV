package com.lyapunov.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.lyapunov.chaos.ChaosCommand;
import com.lyapunov.chaos.ChaosCommandRepository;
import com.lyapunov.cli.LyapunovVersionProvider;
import com.lyapunov.repository.ConsumerDeadLetterRepository;
import com.lyapunov.repository.OutboxQueueStats;
import com.lyapunov.repository.OutboxQueueStatsRepository;
import com.lyapunov.repository.ReliabilityMetricsRepository;
import com.lyapunov.repository.WorkerHeartbeat;
import com.lyapunov.repository.WorkerHeartbeatRepository;
import com.lyapunov.workbench.EventInspector;
import com.lyapunov.workbench.ScenarioRunner;
import com.lyapunov.workbench.WorkbenchRepository;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Authenticated REST surface for the LYAPUNOV developer workbench.
 *
 * <p>Every handler delegates to the existing reliability engine; this class
 * owns routing, input validation and principal-scoped authorization only.
 */
final class WorkbenchApi {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern ITEM_PATH = Pattern.compile(
        "^/api/v1/workbench/(collections|scenarios)/([0-9a-fA-F-]{36})$"
    );
    private static final Pattern EVENT_PATH = Pattern.compile(
        "^/api/v1/workbench/events/([0-9a-fA-F-]{36})$"
    );
    private static final Pattern RUN_PATH = Pattern.compile(
        "^/api/v1/workbench/scenarios/runs/([0-9a-fA-F-]{36})$"
    );

    private final WorkbenchRepository repository;
    private final EventInspector inspector;
    private final ScenarioRunner scenarioRunner;
    private final OutboxQueueStatsRepository queueStatsRepository;
    private final WorkerHeartbeatRepository heartbeatRepository;
    private final ConsumerDeadLetterRepository deadLetterRepository;
    private final ChaosCommandRepository chaosRepository;
    private final ReliabilityMetricsRepository metricsRepository;
    private final ApiAuthPolicy auth;

    WorkbenchApi(DataSource dataSource, ApiAuthPolicy auth) {
        this.auth = java.util.Objects.requireNonNull(auth, "auth must not be null");
        this.repository = new WorkbenchRepository(dataSource);
        this.inspector = new EventInspector(dataSource);
        this.scenarioRunner = new ScenarioRunner(dataSource);
        this.queueStatsRepository = new OutboxQueueStatsRepository(dataSource);
        this.heartbeatRepository = new WorkerHeartbeatRepository(dataSource);
        this.deadLetterRepository = new ConsumerDeadLetterRepository(dataSource);
        this.chaosRepository = new ChaosCommandRepository(dataSource);
        this.metricsRepository = new ReliabilityMetricsRepository(dataSource);
    }

    int handle(
        com.sun.net.httpserver.HttpExchange exchange,
        String path,
        ApiPrincipal principal,
        String correlationId
    ) throws Exception {
        String method = exchange.getRequestMethod();
        Map<String, String> query = ReliabilityApiServer.parseQuery(
            exchange.getRequestURI().getRawQuery()
        );

        if ("/api/v1/workbench/openapi.json".equals(path)) {
            requireMethod(method, "GET");
            requireRole(exchange, ApiAuthPolicy.EVENTS_READ);
            return sendJson(exchange, 200, openApi());
        }
        if ("/api/v1/workbench/dashboard".equals(path)) {
            requireMethod(method, "GET");
            requireRole(exchange, ApiAuthPolicy.EVENTS_READ);
            return sendJson(exchange, 200, dashboard());
        }
        if ("/api/v1/workbench/events".equals(path)) {
            requireMethod(method, "GET");
            requireRole(exchange, ApiAuthPolicy.EVENTS_READ);
            return sendJson(exchange, 200, inspector.listEvents(query));
        }
        Matcher eventMatcher = EVENT_PATH.matcher(path);
        if (eventMatcher.matches()) {
            requireMethod(method, "GET");
            requireRole(exchange, ApiAuthPolicy.EVENTS_READ);
            var found = inspector.inspect(uuid(eventMatcher.group(1)));
            if (found.isEmpty()) {
                return ReliabilityApiServer.sendError(
                    exchange, 404, "NOT_FOUND", "No outbox event with that id"
                );
            }
            return sendJson(exchange, 200, found.get());
        }
        if ("/api/v1/workbench/collections".equals(path)) {
            return handleCollections(exchange, method, principal);
        }
        Matcher itemMatcher = ITEM_PATH.matcher(path);
        if (itemMatcher.matches()) {
            return handleItem(
                exchange, method, principal,
                itemMatcher.group(1), uuid(itemMatcher.group(2))
            );
        }
        if ("/api/v1/workbench/scenarios/run".equals(path)) {
            requireMethod(method, "POST");
            requireRole(exchange, ApiAuthPolicy.EVENTS_WRITE);
            JsonNode body = ReliabilityApiServer.readJson(exchange);
            JsonNode faults = body.get("faults");
            if (faults != null && faults.isArray() && !faults.isEmpty()) {
                requireRole(exchange, ApiAuthPolicy.CHAOS_CONTROL);
            }
            return runScenario(exchange, body, principal, correlationId);
        }
        if ("/api/v1/workbench/scenarios/runs".equals(path)) {
            requireMethod(method, "GET");
            requireRole(exchange, ApiAuthPolicy.EVENTS_READ);
            int limit = parseLimit(query.getOrDefault("limit", "25"), 1, 100);
            ObjectNode response = JSON.createObjectNode();
            ArrayNode runs = repository.listRuns(principal.subject(), limit);
            response.put("count", runs.size());
            response.set("runs", runs);
            return sendJson(exchange, 200, response);
        }
        Matcher runMatcher = RUN_PATH.matcher(path);
        if (runMatcher.matches()) {
            requireMethod(method, "GET");
            requireRole(exchange, ApiAuthPolicy.EVENTS_READ);
            var found = repository.findRun(principal.subject(), uuid(runMatcher.group(1)));
            if (found.isEmpty()) {
                return ReliabilityApiServer.sendError(
                    exchange, 404, "NOT_FOUND", "No scenario run with that id"
                );
            }
            return sendJson(exchange, 200, found.get());
        }
        if ("/api/v1/workbench/scenarios".equals(path)) {
            return handleScenarios(exchange, method, principal);
        }

        return ReliabilityApiServer.sendError(
            exchange, 404, "NOT_FOUND", "The requested endpoint does not exist"
        );
    }

    private int handleCollections(
        com.sun.net.httpserver.HttpExchange exchange,
        String method,
        ApiPrincipal principal
    ) throws Exception {
        String subject = principal.subject();
        if ("GET".equals(method)) {
            requireRole(exchange, ApiAuthPolicy.EVENTS_READ);
            ObjectNode response = JSON.createObjectNode();
            ArrayNode items = repository.listCollections(subject);
            response.put("count", items.size());
            response.set("collections", items);
            return sendJson(exchange, 200, response);
        }
        if ("POST".equals(method)) {
            requireRole(exchange, ApiAuthPolicy.EVENTS_WRITE);
            JsonNode body = ReliabilityApiServer.readJson(exchange);
            String name = ReliabilityApiServer.requiredText(body, "name", 200);
            String description = optionalText(body, "description", 2000);
            JsonNode events = validateEvents(body.get("events"));
            ObjectNode created = repository.createCollection(
                subject, name, description, events
            );
            return sendJson(exchange, 201, created);
        }
        throw new ReliabilityApiServer.MethodNotAllowedException("GET, POST");
    }

    private int handleScenarios(
        com.sun.net.httpserver.HttpExchange exchange,
        String method,
        ApiPrincipal principal
    ) throws Exception {
        String subject = principal.subject();
        if ("GET".equals(method)) {
            requireRole(exchange, ApiAuthPolicy.EVENTS_READ);
            ObjectNode response = JSON.createObjectNode();
            ArrayNode items = repository.listScenarios(subject);
            response.put("count", items.size());
            response.set("scenarios", items);
            return sendJson(exchange, 200, response);
        }
        if ("POST".equals(method)) {
            requireRole(exchange, ApiAuthPolicy.EVENTS_WRITE);
            JsonNode body = ReliabilityApiServer.readJson(exchange);
            String name = ReliabilityApiServer.requiredText(body, "name", 200);
            String description = optionalText(body, "description", 2000);
            JsonNode definition = body.get("definition");
            if (definition == null || !definition.isObject()) {
                throw new IllegalArgumentException("definition must be a JSON object");
            }
            if (definition.path("faults").isArray()
                && !definition.path("faults").isEmpty()) {
                requireRole(exchange, ApiAuthPolicy.CHAOS_CONTROL);
            }
            ObjectNode created = repository.createScenario(
                subject, name, description, definition
            );
            return sendJson(exchange, 201, created);
        }
        throw new ReliabilityApiServer.MethodNotAllowedException("GET, POST");
    }

    private int handleItem(
        com.sun.net.httpserver.HttpExchange exchange,
        String method,
        ApiPrincipal principal,
        String kind,
        UUID id
    ) throws Exception {
        String subject = principal.subject();
        boolean collection = "collections".equals(kind);
        if ("GET".equals(method)) {
            requireRole(exchange, ApiAuthPolicy.EVENTS_READ);
            var found = collection
                ? repository.findCollection(subject, id)
                : repository.findScenario(subject, id);
            if (found.isEmpty()) {
                return ReliabilityApiServer.sendError(
                    exchange, 404, "NOT_FOUND", "No " + kind.replace("s", "") + " with that id"
                );
            }
            return sendJson(exchange, 200, found.get());
        }
        if ("PUT".equals(method)) {
            requireRole(exchange, ApiAuthPolicy.EVENTS_WRITE);
            JsonNode body = ReliabilityApiServer.readJson(exchange);
            String name = ReliabilityApiServer.requiredText(body, "name", 200);
            String description = optionalText(body, "description", 2000);
            var updated = collection
                ? repository.updateCollection(
                    subject, id, name, description,
                    validateEvents(body.get("events"))
                )
                : repository.updateScenario(
                    subject, id, name, description,
                    definition(body.get("definition"), exchange)
                );
            if (updated.isEmpty()) {
                return ReliabilityApiServer.sendError(
                    exchange, 404, "NOT_FOUND", "No " + kind.replace("s", "") + " with that id"
                );
            }
            return sendJson(exchange, 200, updated.get());
        }
        if ("DELETE".equals(method)) {
            requireRole(exchange, ApiAuthPolicy.EVENTS_WRITE);
            boolean deleted = collection
                ? repository.deleteCollection(subject, id)
                : repository.deleteScenario(subject, id);
            if (!deleted) {
                return ReliabilityApiServer.sendError(
                    exchange, 404, "NOT_FOUND", "No " + kind.replace("s", "") + " with that id"
                );
            }
            ObjectNode response = JSON.createObjectNode();
            response.put("deleted", true);
            response.put("id", id.toString());
            return sendJson(exchange, 200, response);
        }
        throw new ReliabilityApiServer.MethodNotAllowedException("GET, PUT, DELETE");
    }

    private JsonNode definition(
        JsonNode definition,
        com.sun.net.httpserver.HttpExchange exchange
    ) {
        if (definition == null || !definition.isObject()) {
            throw new IllegalArgumentException("definition must be a JSON object");
        }
        if (definition.path("faults").isArray()
            && !definition.path("faults").isEmpty()) {
            requireRole(exchange, ApiAuthPolicy.CHAOS_CONTROL);
        }
        return definition;
    }

    private int runScenario(
        com.sun.net.httpserver.HttpExchange exchange,
        JsonNode body,
        ApiPrincipal principal,
        String correlationId
    ) throws Exception {
        UUID scenarioId = null;
        String scenarioName = "ad-hoc-scenario";
        JsonNode definition = body.get("definition");

        if (body.hasNonNull("scenarioId")) {
            scenarioId = uuid(body.get("scenarioId").asText());
            var saved = repository.findScenario(principal.subject(), scenarioId);
            if (saved.isEmpty()) {
                return ReliabilityApiServer.sendError(
                    exchange, 404, "NOT_FOUND", "No scenario with that id"
                );
            }
            scenarioName = saved.get().path("name").asText();
            if (definition == null) {
                definition = saved.get().path("definition");
            }
        }
        if (body.hasNonNull("name") && !body.get("name").asText().isBlank()) {
            scenarioName = body.get("name").asText().trim();
        }
        if (scenarioName.length() > 200) {
            throw new IllegalArgumentException("name exceeds 200 characters");
        }
        if (definition == null) {
            throw new IllegalArgumentException("definition is required");
        }
        if (definition.path("faults").isArray()
            && !definition.path("faults").isEmpty()) {
            requireRole(exchange, ApiAuthPolicy.CHAOS_CONTROL);
        }

        ObjectNode report = scenarioRunner.run(
            principal.subject(), scenarioName, scenarioId, correlationId, definition
        );
        ObjectNode saved = repository.saveRun(principal.subject(), scenarioId, report);
        return sendJson(exchange, 200, saved);
    }

    private ObjectNode dashboard() throws Exception {
        OutboxQueueStats stats = queueStatsRepository.snapshot();
        List<WorkerHeartbeat> workers =
            heartbeatRepository.findAll(Duration.ofSeconds(30));

        ObjectNode response = JSON.createObjectNode();
        ObjectNode queue = response.putObject("queue");
        queue.put("pending", stats.pending());
        queue.put("claimed", stats.claimed());
        queue.put("published", stats.published());
        queue.put("dead", stats.dead());
        queue.put("skipped", stats.skipped());
        queue.put("retriesDue", stats.retriesDue());
        queue.put("expiredClaims", stats.expiredClaims());
        queue.put("oldestPendingAt", instant(stats.oldestPendingAt()));
        queue.put("snapshotAt", instant(stats.snapshotAt()));

        response.put("activeWorkers", workers.stream()
            .filter(worker -> !worker.stale()).count());
        response.put("staleWorkers", workers.stream()
            .filter(WorkerHeartbeat::stale).count());

        ObjectNode dlq = response.putObject("deadLetters");
        dlq.put("outboxDead", stats.dead());
        dlq.put("consumerOpen", metricsRepository.snapshot().consumerDeadLetters());

        var activeChaos = chaosRepository.active();
        ObjectNode chaos = response.putObject("activeChaos");
        if (activeChaos.isEmpty()) {
            chaos.putNull("fault");
        } else {
            ChaosCommand command = activeChaos.get();
            chaos.put("fault", command.fault().name());
            chaos.put("requestedBy", command.requestedBy());
            chaos.put("expiresAt", command.expiresAt().toString());
        }

        response.set("recentEvents", inspector.listEvents(Map.of("limit", "8"))
            .path("events"));
        return response;
    }

    private static JsonNode validateEvents(JsonNode eventsNode) {
        if (eventsNode == null || !eventsNode.isArray() || eventsNode.isEmpty()
            || eventsNode.size() > 50) {
            throw new IllegalArgumentException(
                "events must be an array with 1 to 50 items"
            );
        }
        for (JsonNode item : eventsNode) {
            if (item == null || !item.isObject()) {
                throw new IllegalArgumentException("Each event must be a JSON object");
            }
            for (String field : List.of("aggregateType", "aggregateId", "eventType")) {
                JsonNode value = item.get(field);
                if (value == null || !value.isTextual() || value.asText().isBlank()) {
                    throw new IllegalArgumentException(
                        field + " must be a non-blank string"
                    );
                }
            }
            if (item.get("payload") == null || item.get("payload").isNull()) {
                throw new IllegalArgumentException("Event payload is required");
            }
        }
        return eventsNode;
    }

    private static String optionalText(JsonNode body, String field, int max) {
        JsonNode value = body.get(field);
        if (value == null || value.isNull()) {
            return "";
        }
        if (!value.isTextual()) {
            throw new IllegalArgumentException(field + " must be a string");
        }
        String text = value.asText().trim();
        if (text.length() > max) {
            throw new IllegalArgumentException(field + " exceeds " + max + " characters");
        }
        return text;
    }

    private static void requireMethod(String actual, String allowed) {
        if (!allowed.equals(actual)) {
            throw new ReliabilityApiServer.MethodNotAllowedException(allowed);
        }
    }

    private void requireRole(
        com.sun.net.httpserver.HttpExchange exchange,
        String role
    ) {
        auth.authorize(exchange, role);
    }

    private static UUID uuid(String value) {
        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException("Invalid UUID: " + value);
        }
    }

    private static int parseLimit(String value, int min, int max) {
        int parsed;
        try {
            parsed = Integer.parseInt(value);
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("limit must be a valid integer");
        }
        if (parsed < min || parsed > max) {
            throw new IllegalArgumentException(
                "limit must be between " + min + " and " + max
            );
        }
        return parsed;
    }

    private static String instant(java.time.Instant instant) {
        return instant == null ? null : instant.toString();
    }

    private static int sendJson(
        com.sun.net.httpserver.HttpExchange exchange,
        int status,
        Object body
    ) throws IOException {
        return ReliabilityApiServer.sendJson(exchange, status, body);
    }

    private static JsonNode openApi() throws Exception {
        String spec = """
            {
              "openapi": "3.0.3",
              "info": {
                "title": "LYAPUNOV Workbench API",
                "version": "__LYAPUNOV_VERSION__",
                "description": "Event composer, inspector and declarative reliability scenarios on top of the LYAPUNOV engine."
              },
              "servers": [{"url": "/"}],
              "components": {
                "securitySchemes": {
                  "bearerAuth": {"type": "http", "scheme": "bearer"},
                  "apiKey": {"type": "apiKey", "name": "X-API-Key", "in": "header"}
                }
              },
              "security": [{"bearerAuth": []}, {"apiKey": []}],
              "paths": {
                "/api/v1/workbench/dashboard": {"get": {"summary": "Queue, worker, DLQ and chaos summary", "responses": {"200": {"description": "Dashboard snapshot"}}}},
                "/api/v1/workbench/events": {"get": {"summary": "List outbox events with status/aggregateType/correlationId filters", "responses": {"200": {"description": "Event list"}}}},
                "/api/v1/workbench/events/{eventId}": {"get": {"summary": "Inspect event lifecycle timeline, inbox deduplication and diagnosis", "parameters": [{"name": "eventId", "in": "path", "required": true, "schema": {"type": "string", "format": "uuid"}}], "responses": {"200": {"description": "Event inspector report"}, "404": {"description": "Event not found"}}}},
                "/api/v1/workbench/collections": {"get": {"summary": "List saved event collections", "responses": {"200": {"description": "Collections"}}}, "post": {"summary": "Create event collection", "responses": {"201": {"description": "Created"}}}},
                "/api/v1/workbench/collections/{id}": {"get": {"summary": "Get collection", "responses": {"200": {"description": "Collection"}}}, "put": {"summary": "Update collection", "responses": {"200": {"description": "Updated"}}}, "delete": {"summary": "Delete collection", "responses": {"200": {"description": "Deleted"}}}},
                "/api/v1/workbench/scenarios": {"get": {"summary": "List declarative scenarios", "responses": {"200": {"description": "Scenarios"}}}, "post": {"summary": "Create scenario (requires chaos:control when faults are present)", "responses": {"201": {"description": "Created"}}}},
                "/api/v1/workbench/scenarios/{id}": {"get": {"summary": "Get scenario", "responses": {"200": {"description": "Scenario"}}}, "put": {"summary": "Update scenario", "responses": {"200": {"description": "Updated"}}}, "delete": {"summary": "Delete scenario", "responses": {"200": {"description": "Deleted"}}}},
                "/api/v1/workbench/scenarios/run": {"post": {"summary": "Execute a scenario and persist its evidence report", "responses": {"200": {"description": "Scenario execution report"}}}},
                "/api/v1/workbench/scenarios/runs": {"get": {"summary": "List scenario execution runs", "responses": {"200": {"description": "Run history"}}}},
                "/api/v1/workbench/scenarios/runs/{id}": {"get": {"summary": "Get a scenario execution report", "responses": {"200": {"description": "Run report"}}}},
                "/api/v1/workbench/openapi.json": {"get": {"summary": "This OpenAPI document", "responses": {"200": {"description": "OpenAPI 3.0.3 JSON"}}}}
              }
            }
            """;
        String versionedSpec = spec.replace(
            "__LYAPUNOV_VERSION__", LyapunovVersionProvider.version()
        );
        return JSON.readTree(versionedSpec.getBytes(StandardCharsets.UTF_8));
    }
}
