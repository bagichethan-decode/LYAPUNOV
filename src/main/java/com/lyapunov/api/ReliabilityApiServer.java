package com.lyapunov.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.lyapunov.metrics.ApiMetrics;
import com.lyapunov.metrics.OperationalMetricsCollector;
import com.lyapunov.metrics.ReliabilityMetricsFormatter;
import com.lyapunov.metrics.ReliabilityMetricsSnapshot;
import com.lyapunov.model.OutboxEvent;
import com.lyapunov.repository.OutboxRepository;
import com.lyapunov.repository.ReliabilityMetricsRepository;
import com.lyapunov.repository.WorkerHeartbeat;
import com.lyapunov.repository.WorkerHeartbeatRepository;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;

public final class ReliabilityApiServer implements AutoCloseable {

    private static final int MAX_BODY_BYTES = 1_048_576;
    private static final ObjectMapper JSON = new ObjectMapper();

    private final HttpServer server;
    private final ExecutorService executor;
    private final DataSource dataSource;
    private final OutboxRepository outboxRepository;
    private final WorkerHeartbeatRepository heartbeatRepository;
    private final ReliabilityMetricsRepository reliabilityMetricsRepository;
    private final ApiAuthPolicy auth;
    private final ApiIdempotencyStore idempotencyStore;
    private final ConsumerDeadLetterApi consumerDeadLetterApi;
    private final ChaosApi chaosApi;
    private final WorkbenchApi workbenchApi;
    private final ApiMetrics apiMetrics = new ApiMetrics();
    private final OperationalMetricsCollector operationalMetricsCollector;
    private final java.util.Set<String> corsOrigins;

    /**
     * Creates a server with authentication disabled. Only for isolated tests
     * and explicitly opted-in local demos; production callers must pass an
     * {@link ApiAuthPolicy} built from configured tokens.
     */
    public ReliabilityApiServer(
        String host,
        int port,
        DataSource dataSource
    ) throws IOException {
        this(host, port, dataSource, ApiAuthPolicy.open());
    }

    public ReliabilityApiServer(
        String host,
        int port,
        DataSource dataSource,
        ApiAuthPolicy auth
    ) throws IOException {
        this(host, port, dataSource, auth, null);
    }

    /** Package-private hook for tests with an ephemeral Kafka broker. */
    ReliabilityApiServer(
        String host,
        int port,
        DataSource dataSource,
        ApiAuthPolicy auth,
        java.util.function.Supplier<
            org.apache.kafka.clients.producer.Producer<String, String>
        > dlqProducer
    ) throws IOException {

        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("Host must not be blank");
        }
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("Port must be between 1 and 65535");
        }
        if (dataSource == null) {
            throw new IllegalArgumentException("DataSource is required");
        }

        this.dataSource = dataSource;
        this.outboxRepository = new OutboxRepository(dataSource);
        this.heartbeatRepository = new WorkerHeartbeatRepository(dataSource);
        this.reliabilityMetricsRepository = new ReliabilityMetricsRepository(dataSource);
        this.auth = java.util.Objects.requireNonNull(auth, "auth must not be null");
        this.idempotencyStore = new ApiIdempotencyStore(dataSource);
        this.consumerDeadLetterApi = new ConsumerDeadLetterApi(dataSource, dlqProducer);
        this.chaosApi = new ChaosApi(dataSource);
        this.workbenchApi = new WorkbenchApi(dataSource, auth);
        String origins = com.lyapunov.config.Env.get(
            "LYAPUNOV_WORKBENCH_CORS_ORIGINS",
            "http://localhost:5173,http://127.0.0.1:5173,"
                + "http://localhost:8081,http://127.0.0.1:8081"
        );
        this.corsOrigins = java.util.Arrays.stream(origins.split(","))
            .map(String::trim)
            .filter(value -> !value.isEmpty())
            .collect(java.util.stream.Collectors.toUnmodifiableSet());
        this.operationalMetricsCollector = new OperationalMetricsCollector(
            dataSource,
            com.lyapunov.config.Env.get("KAFKA_BOOTSTRAP_SERVERS", ""),
            com.lyapunov.config.Env.get("LYAPUNOV_CONSUMER_GROUP_ID", "lyapunov-consumer"),
            com.lyapunov.config.Env.get("LYAPUNOV_KAFKA_TOPIC", "lyapunov.events")
        );

        this.server = HttpServer.create(
            new InetSocketAddress(host, port), 64
        );

        ThreadFactory factory = task -> {
            Thread thread = new Thread(task, "lyapunov-api");
            thread.setDaemon(false);
            return thread;
        };

        this.executor = Executors.newFixedThreadPool(8, factory);
        server.setExecutor(executor);
        server.createContext("/health", this::handleHealth);
        server.createContext("/metrics", this::handleMetrics);
        server.createContext("/api/", this::handleAuthenticated);
        server.createContext("/", this::handleStatic);
    }

    private void applyCors(HttpExchange exchange) {
        String origin = exchange.getRequestHeaders().getFirst("Origin");
        if (origin != null && corsOrigins.contains(origin)) {
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", origin);
            exchange.getResponseHeaders().set("Vary", "Origin");
            exchange.getResponseHeaders().set(
                "Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS"
            );
            exchange.getResponseHeaders().set(
                "Access-Control-Allow-Headers",
                "Authorization, Content-Type, X-API-Key, Idempotency-Key, "
                    + "X-Correlation-Id"
            );
            exchange.getResponseHeaders().set(
                "Access-Control-Expose-Headers",
                "X-Correlation-Id, Idempotency-Replayed, Idempotency-Key"
            );
            exchange.getResponseHeaders().set("Access-Control-Max-Age", "600");
        }
    }

    private void handleStatic(HttpExchange exchange) throws IOException {
        applyCors(exchange);
        String method = exchange.getRequestMethod();
        if ("OPTIONS".equals(method)) {
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
            return;
        }
        if (!"GET".equals(method) && !"HEAD".equals(method)) {
            sendError(exchange, 405, "METHOD_NOT_ALLOWED", "Allowed method: GET");
            exchange.close();
            return;
        }
        String rawPath = exchange.getRequestURI().getPath();
        String resource = rawPath == null || rawPath.equals("/")
            ? "index.html"
            : rawPath.substring(1);
        String safePath = resource.replace('\\', '/');
        boolean isAsset = !safePath.equals("index.html") && safePath.contains(".");
        if (safePath.contains("..") || !safePath.matches("[A-Za-z0-9._/-]+")) {
            sendError(exchange, 400, "INVALID_REQUEST", "Invalid resource path");
            exchange.close();
            return;
        }
        if (isAsset && !safePath.startsWith("assets/")
            && !safePath.equals("favicon.svg")) {
            sendError(exchange, 404, "NOT_FOUND", "Resource not found");
            exchange.close();
            return;
        }

        String classpathResource = "/workbench/" + safePath;
        byte[] bytes = null;
        try (InputStream input = getClass().getResourceAsStream(classpathResource)) {
            if (input != null) {
                bytes = input.readAllBytes();
            }
        }
        if (bytes == null && isAsset) {
            sendError(exchange, 404, "NOT_FOUND", "Resource not found");
            exchange.close();
            return;
        }
        if (bytes == null) {
            // SPA fallback for client-side routes.
            try (InputStream input = getClass().getResourceAsStream(
                "/workbench/index.html"
            )) {
                if (input != null) {
                    bytes = input.readAllBytes();
                }
            }
        }
        if (bytes == null) {
            byte[] message = ("LYAPUNOV workbench UI is not bundled in this build. "
                + "Build it with 'npm --prefix frontend run build' and rebuild the JAR.")
                .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set(
                "Content-Type", "text/plain; charset=utf-8"
            );
            exchange.sendResponseHeaders(503, message.length);
            try (var output = exchange.getResponseBody()) {
                output.write(message);
            }
            exchange.close();
            return;
        }

        exchange.getResponseHeaders().set(
            "Content-Type", contentType(safePath)
        );
        exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
        exchange.getResponseHeaders().set(
            "Content-Security-Policy",
            "default-src 'self'; connect-src 'self'; script-src 'self'; "
                + "style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
                + "object-src 'none'; base-uri 'none'; frame-ancestors 'none'"
        );
        exchange.getResponseHeaders().set("Cache-Control", "no-cache");
        exchange.sendResponseHeaders(200, "HEAD".equals(method) ? -1 : bytes.length);
        if (!"HEAD".equals(method)) {
            try (var output = exchange.getResponseBody()) {
                output.write(bytes);
            }
        }
        exchange.close();
    }

    private static String contentType(String path) {
        if (path.endsWith(".js")) return "application/javascript; charset=utf-8";
        if (path.endsWith(".css")) return "text/css; charset=utf-8";
        if (path.endsWith(".svg")) return "image/svg+xml";
        if (path.endsWith(".json")) return "application/json; charset=utf-8";
        if (path.endsWith(".png")) return "image/png";
        if (path.endsWith(".ico")) return "image/x-icon";
        if (path.endsWith(".woff2")) return "font/woff2";
        return "text/html; charset=utf-8";
    }

    private void handleAuthenticated(HttpExchange exchange) throws IOException {
        applyCors(exchange);
        if ("OPTIONS".equals(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
            return;
        }
        long start = System.nanoTime();
        String method = exchange.getRequestMethod();
        String route = normalizeRoute(exchange.getRequestURI().getPath());
        String correlationId = correlationId(exchange);
        exchange.getResponseHeaders().set("X-Correlation-Id", correlationId);
        int status = 500;
        try {
            String path = exchange.getRequestURI().getPath();

            if ("/api/v1/events".equals(path)) {
                require("POST", method, "POST");
                authorize(exchange, ApiAuthPolicy.EVENTS_WRITE);
                status = 202; // createEvent sends actual status; updated below via wrapper
                status = createEvent(exchange, correlationId);
                return;
            }
            if ("/api/v1/events/dead".equals(path)) {
                require("GET", method, "GET");
                authorize(exchange, ApiAuthPolicy.EVENTS_READ);
                status = listDeadEvents(exchange);
                return;
            }
            if ("/api/v1/workers".equals(path)) {
                require("GET", method, "GET");
                authorize(exchange, ApiAuthPolicy.WORKERS_READ);
                status = handleWorkers(exchange);
                return;
            }
            if ("/api/v1/chaos".equals(path)) {
                ApiPrincipal principal = authorize(exchange, ApiAuthPolicy.CHAOS_CONTROL);
                status = chaosApi.handle(exchange, path, principal);
                return;
            }
            if (path.equals("/api/v1/consumer-dead-letters")
                || path.startsWith("/api/v1/consumer-dead-letters/")) {
                ApiPrincipal principal = authorize(exchange, ApiAuthPolicy.DLQ_OPERATOR);
                status = consumerDeadLetterApi.handle(exchange, path, principal);
                return;
            }
            if (path.startsWith("/api/v1/workbench/")) {
                ApiPrincipal principal = authorize(exchange, ApiAuthPolicy.EVENTS_READ);
                status = workbenchApi.handle(exchange, path, principal, correlationId);
                return;
            }

            status = 404;
            sendError(exchange, 404, "NOT_FOUND",
                "The requested endpoint does not exist");
        } catch (ApiAuthException unauthorized) {
            apiMetrics.recordAuthFailure();
            status = unauthorized.status();
            if (unauthorized.status() == 401) {
                exchange.getResponseHeaders().set(
                    "WWW-Authenticate", "Bearer realm=\"LYAPUNOV\""
                );
            }
            sendError(exchange, unauthorized.status(), unauthorized.code(),
                unauthorized.getMessage());
        } catch (MethodNotAllowedException notAllowed) {
            status = 405;
            sendMethodNotAllowed(exchange, notAllowed.allowed());
        } catch (ApiIdempotencyStore.IdempotencyConflictException conflict) {
            status = 409;
            sendError(exchange, 409, "IDEMPOTENCY_CONFLICT", safeMessage(conflict));
        } catch (IllegalStateException conflict) {
            status = 409;
            sendError(exchange, 409, "CONFLICT", safeMessage(conflict));
        } catch (IllegalArgumentException exception) {
            status = 400;
            sendError(exchange, 400, "INVALID_REQUEST", safeMessage(exception));
        } catch (Exception exception) {
            status = 500;
            org.slf4j.LoggerFactory.getLogger(ReliabilityApiServer.class)
                .error("Unhandled error on {} {}", method, route, exception);
            sendError(exchange, 500, "INTERNAL_ERROR",
                "The request could not be completed");
        } finally {
            apiMetrics.record(method, route, status, (System.nanoTime() - start) / 1_000_000);
            exchange.close();
        }
    }

    private ApiPrincipal authorize(HttpExchange exchange, String role) {
        return auth.authorize(exchange, role);
    }

    private static String normalizeRoute(String path) {
        if (path == null) return "unknown";
        if (path.startsWith("/api/v1/consumer-dead-letters/")) return "/api/v1/consumer-dead-letters/{id}";
        if (path.startsWith("/api/v1/workbench/events/")) return "/api/v1/workbench/events/{id}";
        if (path.startsWith("/api/v1/workbench/collections/")) return "/api/v1/workbench/collections/{id}";
        if (path.startsWith("/api/v1/workbench/scenarios/runs/")) return "/api/v1/workbench/scenarios/runs/{id}";
        if (path.startsWith("/api/v1/workbench/scenarios/")) return "/api/v1/workbench/scenarios/{id}";
        return path;
    }

    static String correlationId(HttpExchange exchange) {
        String header = exchange.getRequestHeaders().getFirst("X-Correlation-Id");
        if (header == null || header.isBlank()) {
            return java.util.UUID.randomUUID().toString();
        }
        String value = header.trim();
        if (value.length() > 128) {
            value = value.substring(0, 128);
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == ':';
            if (!ok) {
                return java.util.UUID.randomUUID().toString();
            }
        }
        return value;
    }

    private static void require(String allowed, String actual, String allowHeader)
        throws IOException {
        if (!allowed.equals(actual)) {
            throw new MethodNotAllowedException(allowHeader);
        }
    }

    public void start() {
        server.start();
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        applyCors(exchange);
        long start = System.nanoTime();
        int status = 503;
        try {
            if (!"GET".equals(exchange.getRequestMethod())) {
                status = 405;
                sendMethodNotAllowed(exchange, "GET");
                return;
            }

            try (Connection connection = dataSource.getConnection()) {
                boolean healthy = connection.isValid(3);
                status = healthy ? 200 : 503;
                ObjectNode response = JSON.createObjectNode();
                response.put("service", "LYAPUNOV");
                response.put("status", healthy ? "UP" : "DEGRADED");
                response.put("database", healthy ? "UP" : "DOWN");
                sendJson(exchange, status, response);
            }
        } catch (Exception exception) {
            status = 503;
            sendError(exchange, 503, "DATABASE_UNAVAILABLE",
                "Database health check failed");
        } finally {
            apiMetrics.record(exchange.getRequestMethod(), "/health", status,
                (System.nanoTime() - start) / 1_000_000);
            exchange.close();
        }
    }

    private void handleMetrics(HttpExchange exchange) throws IOException {
        applyCors(exchange);
        long start = System.nanoTime();
        int status = 500;
        try {
            if (!"GET".equals(exchange.getRequestMethod())) {
                status = 405;
                sendMethodNotAllowed(exchange, "GET");
                return;
            }
            authorize(exchange, ApiAuthPolicy.METRICS_READ);
            ReliabilityMetricsSnapshot snapshot = reliabilityMetricsRepository.snapshot();
            var operational = operationalMetricsCollector.collect();
            String body = new ReliabilityMetricsFormatter().format(snapshot, operational, apiMetrics);
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            exchange.sendResponseHeaders(200, bytes.length);
            try (var output = exchange.getResponseBody()) {
                output.write(bytes);
            }
            status = 200;
        } catch (ApiAuthException unauthorized) {
            apiMetrics.recordAuthFailure();
            status = unauthorized.status();
            if (unauthorized.status() == 401) {
                exchange.getResponseHeaders().set("WWW-Authenticate", "Bearer realm=\"LYAPUNOV\"");
            }
            sendError(exchange, unauthorized.status(), unauthorized.code(), unauthorized.getMessage());
        } catch (MethodNotAllowedException notAllowed) {
            status = 405;
            sendMethodNotAllowed(exchange, notAllowed.allowed());
        } catch (Exception exception) {
            status = 500;
            sendError(exchange, 500, "METRICS_UNAVAILABLE", "Could not collect metrics");
        } finally {
            apiMetrics.record(exchange.getRequestMethod(), "/metrics", status,
                (System.nanoTime() - start) / 1_000_000);
            exchange.close();
        }
    }

    private int createEvent(HttpExchange exchange, String correlationId) throws Exception {
        String idempotencyKey = requiredIdempotencyKey(
            exchange.getRequestHeaders().getFirst("Idempotency-Key")
        );

        JsonNode body = readJson(exchange);

        String aggregateType = requiredText(body, "aggregateType", 255);
        String aggregateId = requiredText(body, "aggregateId", 255);
        String eventType = requiredText(body, "eventType", 255);
        UUID callerEventId = optionalEventId(body);

        JsonNode payloadNode = body.get("payload");

        if (payloadNode == null || payloadNode.isNull()) {
            throw new IllegalArgumentException("payload is required");
        }

        String payload = payloadNode.isTextual()
            ? payloadNode.textValue()
            : JSON.writeValueAsString(payloadNode);

        if (payload.isBlank()) {
            throw new IllegalArgumentException("payload must not be blank");
        }

        if (payload.length() > MAX_BODY_BYTES) {
            throw new IllegalArgumentException("payload is too large");
        }

        ApiPrincipal principal = auth.authorize(exchange, ApiAuthPolicy.EVENTS_WRITE);
        String requestHash = ApiIdempotencyStore.hashRequest(body);

        ApiIdempotencyStore.IdempotencyResult result =
            idempotencyStore.execute(
                idempotencyKey,
                ApiIdempotencyStore.SCOPE_CREATE_EVENT,
                requestHash,
                principal.subject(),
                (connection, eventId) -> outboxRepository.enqueue(
                    connection,
                    callerEventId != null ? callerEventId : eventId,
                    aggregateType,
                    aggregateId,
                    eventType,
                    payload,
                    correlationId
                )
            );

        exchange.getResponseHeaders().set("Idempotency-Key", idempotencyKey);
        exchange.getResponseHeaders().set(
            "Idempotency-Replayed", Boolean.toString(result.replayed())
        );
        return sendJson(exchange, result.status(), result.body());
    }

    private static String requiredIdempotencyKey(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                "Idempotency-Key header is required for POST /api/v1/events"
            );
        }
        String key = value.trim();
        if (key.length() > 255) {
            throw new IllegalArgumentException(
                "Idempotency-Key must not exceed 255 characters"
            );
        }
        for (int i = 0; i < key.length(); i++) {
            char c = key.charAt(i);
            if (c < 0x21 || c > 0x7e) {
                throw new IllegalArgumentException(
                    "Idempotency-Key must contain only printable ASCII characters"
                );
            }
        }
        return key;
    }

    private static UUID optionalEventId(JsonNode body) {
        JsonNode value = body.get("eventId");
        if (value == null || value.isNull()) {
            return null;
        }
        if (!value.isTextual()) {
            throw new IllegalArgumentException("eventId must be a UUID string");
        }
        try {
            return UUID.fromString(value.textValue().trim());
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException("eventId must be a valid UUID");
        }
    }

    private int listDeadEvents(HttpExchange exchange) throws Exception {
        Map<String, String> query = parseQuery(
            exchange.getRequestURI().getRawQuery()
        );

        int limit = parseInteger(query.getOrDefault("limit", "50"), "limit");
        int offset = parseInteger(query.getOrDefault("offset", "0"), "offset");

        if (limit < 1 || limit > 500) {
            throw new IllegalArgumentException("limit must be between 1 and 500");
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must not be negative");
        }

        List<OutboxEvent> events =
            outboxRepository.listDeadEvents(limit, offset);

        ObjectNode response = JSON.createObjectNode();
        response.put("limit", limit);
        response.put("offset", offset);
        response.put("count", events.size());

        response.set("events", JSON.valueToTree(events));

        return sendJson(exchange, 200, response);
    }

    private int handleWorkers(HttpExchange exchange) throws Exception {
            if (!"GET".equals(exchange.getRequestMethod())) {
                sendMethodNotAllowed(exchange, "GET");
                return 405;
            }

            List<WorkerHeartbeat> workers =
                heartbeatRepository.findAll(Duration.ofSeconds(30));

            // Instant values are serialized explicitly so the API works without
            // depending on jackson-datatype-jsr310 at runtime.
            ArrayNode workerNodes = JSON.createArrayNode();
            for (WorkerHeartbeat worker : workers) {
                ObjectNode node = workerNodes.addObject();
                node.put("workerId", worker.workerId());
                node.put("instanceId", worker.instanceId());
                node.put("status", worker.status());
                node.put("startedAt", worker.startedAt().toString());
                node.put("lastSeenAt", worker.lastSeenAt().toString());
                if (worker.lastSuccessfulPublishAt() == null) {
                    node.putNull("lastSuccessfulPublishAt");
                } else {
                    node.put(
                        "lastSuccessfulPublishAt",
                        worker.lastSuccessfulPublishAt().toString()
                    );
                }
                node.put("publishedCount", worker.publishedCount());
                node.put("failedCount", worker.failedCount());
                node.put("staleClaimCount", worker.staleClaimCount());
                if (worker.lastError() == null) {
                    node.putNull("lastError");
                } else {
                    node.put("lastError", worker.lastError());
                }
                node.put("stale", worker.stale());
            }

            ObjectNode response = JSON.createObjectNode();
            response.put("count", workers.size());
            response.set("workers", workerNodes);

            return sendJson(exchange, 200, response);
    }

    static JsonNode readJson(HttpExchange exchange) throws IOException {
        String contentType = exchange.getRequestHeaders()
            .getFirst("Content-Type");

        if (contentType == null ||
            !contentType.split(";", 2)[0].trim()
                .equalsIgnoreCase("application/json")) {
            throw new IllegalArgumentException(
                "Content-Type must be application/json"
            );
        }

        byte[] bytes;

        try (InputStream input = exchange.getRequestBody()) {
            bytes = input.readNBytes(MAX_BODY_BYTES + 1);
        }

        if (bytes.length == 0) {
            throw new IllegalArgumentException("Request body is required");
        }

        if (bytes.length > MAX_BODY_BYTES) {
            throw new IllegalArgumentException("Request body is too large");
        }

        JsonNode body;

        try {
            body = JSON.readTree(bytes);
        } catch (JsonProcessingException exception) {
            throw new IllegalArgumentException("Request body contains invalid JSON");
        }

        if (body == null || !body.isObject()) {
            throw new IllegalArgumentException(
                "Request body must be a JSON object"
            );
        }

        return body;
    }
    static String requiredText(
        JsonNode body,
        String field,
        int maxLength
    ) {
        JsonNode value = body.get(field);

        if (value == null || !value.isTextual()) {
            throw new IllegalArgumentException(
                field + " must be a string"
            );
        }

        String text = value.textValue().trim();

        if (text.isBlank()) {
            throw new IllegalArgumentException(
                field + " must not be blank"
            );
        }

        if (text.length() > maxLength) {
            throw new IllegalArgumentException(
                field + " exceeds " + maxLength + " characters"
            );
        }

        return text;
    }

    static int parseInteger(String value, String field) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(
                field + " must be a valid integer"
            );
        }
    }

    static Map<String, String> parseQuery(String rawQuery) {
        if (rawQuery == null || rawQuery.isBlank()) {
            return Map.of();
        }

        java.util.HashMap<String, String> values =
            new java.util.HashMap<>();

        for (String part : rawQuery.split("&")) {
            String[] pair = part.split("=", 2);

            String key = URLDecoder.decode(
                pair[0], StandardCharsets.UTF_8
            );

            String value = pair.length > 1
                ? URLDecoder.decode(pair[1], StandardCharsets.UTF_8)
                : "";

            if (values.putIfAbsent(key, value) != null) {
                throw new IllegalArgumentException(
                    "Duplicate query parameter: " + key
                );
            }
        }

        return values;
    }

    private static String safeMessage(Exception exception) {
        String message = exception.getMessage();
        return message == null ? "Invalid request" : message;
    }

    private static int sendMethodNotAllowed(
        HttpExchange exchange,
        String allowed
    ) throws IOException {
        exchange.getResponseHeaders().set("Allow", allowed);
        return sendError(exchange, 405, "METHOD_NOT_ALLOWED",
            "Allowed method: " + allowed);
    }

    static int sendError(
        HttpExchange exchange,
        int status,
        String code,
        String message
    ) throws IOException {
        ObjectNode response = JSON.createObjectNode();
        response.put("error", code);
        response.put("message", message);
        return sendJson(exchange, status, response);
    }

    static int sendJson(
        HttpExchange exchange,
        int status,
        Object body
    ) throws IOException {
        byte[] bytes = JSON.writeValueAsBytes(body);

        exchange.getResponseHeaders().set(
            "Content-Type", "application/json; charset=utf-8"
        );
        exchange.getResponseHeaders().set(
            "X-Content-Type-Options", "nosniff"
        );
        exchange.getResponseHeaders().set(
            "Cache-Control", "no-store"
        );

        exchange.sendResponseHeaders(status, bytes.length);

        try (var output = exchange.getResponseBody()) {
            output.write(bytes);
        }
        return status;
    }

    static final class MethodNotAllowedException extends RuntimeException {
        private final String allowed;

        MethodNotAllowedException(String allowed) {
            this.allowed = allowed;
        }

        String allowed() {
            return allowed;
        }
    }

    @Override
    public void close() {
        server.stop(1);
        executor.shutdownNow();
        consumerDeadLetterApi.close();
    }

    public static void main(String[] args) throws Exception {
        String host = com.lyapunov.config.Env.get(
            "LYAPUNOV_API_HOST", "127.0.0.1"
        );

        int port = com.lyapunov.config.Env.integer(
            "LYAPUNOV_API_PORT", 8081
        );
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("API port must be between 1 and 65535");
        }

        // LYAPUNOV_JDBC_URL is canonical; LYAPUNOV_DB_URL remains supported.
        String jdbcUrl = com.lyapunov.config.Env.jdbcUrl();
        String dbUser = requiredEnvironment("LYAPUNOV_DB_USER");
        String dbPassword = requiredEnvironment("LYAPUNOV_DB_PASSWORD");

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(dbUser);
        config.setPassword(dbPassword);
        config.setMaximumPoolSize(5);
        config.setPoolName("lyapunov-api-pool");
        config.setConnectionTimeout(5000);

        HikariDataSource dataSource = new HikariDataSource(config);

        ApiAuthPolicy auth = ApiAuthPolicy.fromEnvironment();
        ReliabilityApiServer api = null;

        try {
            com.lyapunov.schema.SchemaBootstrap.apply(dataSource);
            api = new ReliabilityApiServer(host, port, dataSource, auth);
            api.start();

            System.out.println(
                "LYAPUNOV REST API listening on http://" +
                host + ":" + api.port()
            );

            if (auth.isAuthDisabled()) {
                System.out.println(
                    "WARNING: API authentication explicitly disabled for local demo. "
                        + "Do not expose it to public networks."
                );
            } else {
                System.out.println(
                    "API authentication enabled: " + auth.tokenCount()
                        + " configured token(s); Bearer or X-API-Key required."
                );
            }

            ReliabilityApiServer runningApi = api;

            Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    runningApi.close();
                    dataSource.close();
                })
            );

            new CountDownLatch(1).await();

        } catch (Exception exception) {
            if (api != null) {
                api.close();
            }
            dataSource.close();
            throw exception;
        }
    }

    private static String requiredEnvironment(String name) {
        String value = System.getenv(name);

        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                "Required environment variable is missing: " + name
            );
        }

        return value;
    }
}