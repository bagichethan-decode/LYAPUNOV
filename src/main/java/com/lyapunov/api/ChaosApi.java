package com.lyapunov.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.lyapunov.chaos.ChaosCommand;
import com.lyapunov.chaos.ChaosCommandRepository;
import com.lyapunov.chaos.ChaosFault;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Authenticated REST control plane for bounded chaos commands. Commands are
 * stored in PostgreSQL so already-running workers and consumers observe them.
 */
final class ChaosApi {

    static final long MAX_DURATION_MILLIS = 3_600_000L;

    private static final ObjectMapper JSON = new ObjectMapper();

    private final ChaosCommandRepository repository;

    ChaosApi(DataSource dataSource) {
        this.repository = new ChaosCommandRepository(dataSource);
    }

    void handle(
        com.sun.net.httpserver.HttpExchange exchange,
        String path,
        ApiPrincipal principal
    ) throws Exception {
        if (!"/api/v1/chaos".equals(path)) {
            ReliabilityApiServer.sendError(
                exchange, 404, "NOT_FOUND", "The requested endpoint does not exist"
            );
            return;
        }

        String method = exchange.getRequestMethod();
        if ("GET".equals(method)) {
            list(exchange);
        } else if ("POST".equals(method)) {
            arm(exchange, principal);
        } else if ("DELETE".equals(method)) {
            clear(exchange);
        } else {
            throw new ReliabilityApiServer.MethodNotAllowedException(
                "GET, POST, DELETE"
            );
        }
    }

    private void list(com.sun.net.httpserver.HttpExchange exchange)
        throws Exception {
        Map<String, String> query = ReliabilityApiServer.parseQuery(
            exchange.getRequestURI().getRawQuery()
        );
        int limit = ReliabilityApiServer.parseInteger(
            query.getOrDefault("limit", "10"), "limit"
        );
        if (limit < 1 || limit > 100) {
            throw new IllegalArgumentException("limit must be between 1 and 100");
        }

        List<ChaosCommand> commands = repository.recent(limit);
        ArrayNode items = JSON.createArrayNode();
        for (ChaosCommand command : commands) {
            items.add(ConsumerDeadLetterApi.commandJson(command));
        }
        ObjectNode response = JSON.createObjectNode();
        response.put("count", commands.size());
        response.set("commands", items);
        ReliabilityApiServer.sendJson(exchange, 200, response);
    }

    private void arm(
        com.sun.net.httpserver.HttpExchange exchange,
        ApiPrincipal principal
    ) throws Exception {
        JsonNode body = ReliabilityApiServer.readJson(exchange);
        String rawFault = ReliabilityApiServer.requiredText(body, "fault", 64);
        ChaosFault fault;
        try {
            fault = ChaosFault.parse(rawFault);
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException("Unknown chaos fault: " + rawFault);
        }
        if (fault == ChaosFault.NONE) {
            throw new IllegalArgumentException("fault must not be NONE");
        }

        JsonNode durationNode = body.get("durationMillis");
        if (durationNode == null || !durationNode.isIntegralNumber()) {
            throw new IllegalArgumentException(
                "durationMillis must be a positive integer"
            );
        }
        long durationMillis = durationNode.longValue();
        if (durationMillis < 1 || durationMillis > MAX_DURATION_MILLIS) {
            throw new IllegalArgumentException(
                "durationMillis must be between 1 and " + MAX_DURATION_MILLIS
            );
        }

        String requestedBy = principal.subject();
        JsonNode requestedByNode = body.get("requestedBy");
        if (requestedByNode != null && !requestedByNode.isNull()) {
            if (!requestedByNode.isTextual()
                || !requestedByNode.textValue().equals(requestedBy)) {
                throw new IllegalArgumentException(
                    "requestedBy must match the authenticated principal"
                );
            }
        }

        ChaosCommand command = repository.arm(
            fault, Duration.ofMillis(durationMillis), requestedBy
        );
        ObjectNode response = ConsumerDeadLetterApi.commandJson(command);
        response.put("requestedBy", requestedBy);
        ReliabilityApiServer.sendJson(exchange, 201, response);
    }

    private void clear(com.sun.net.httpserver.HttpExchange exchange)
        throws Exception {
        int cleared = repository.clear();
        ObjectNode response = JSON.createObjectNode();
        response.put("cleared", cleared);
        ReliabilityApiServer.sendJson(exchange, 200, response);
    }
}
