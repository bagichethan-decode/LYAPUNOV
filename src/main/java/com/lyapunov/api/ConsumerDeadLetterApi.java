package com.lyapunov.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.lyapunov.cli.ConsumerDeadLetterCli;
import com.lyapunov.config.Env;
import com.lyapunov.inbox.ConsumerDeadLetterService;
import com.lyapunov.model.ConsumerDeadLetter;
import com.lyapunov.repository.ConsumerDeadLetterRepository;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import javax.sql.DataSource;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Authenticated REST handlers for consumer dead-letter inspection and operator
 * resolution. All mutations are audited with the authenticated principal.
 */
final class ConsumerDeadLetterApi {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern ITEM_PATH = Pattern.compile(
        "^/api/v1/consumer-dead-letters/(\\d+)(?:/(replay|skip))?$"
    );

    private final ConsumerDeadLetterRepository repository;
    private final java.util.function.Supplier<
        org.apache.kafka.clients.producer.Producer<String, String>
    > injectedProducer;
    private KafkaProducer<String, String> producer;

    ConsumerDeadLetterApi(DataSource dataSource) {
        this(dataSource, null);
    }

    /** Optional producer injection for tests using ephemeral Kafka brokers. */
    ConsumerDeadLetterApi(
        DataSource dataSource,
        java.util.function.Supplier<
            org.apache.kafka.clients.producer.Producer<String, String>
        > injectedProducer
    ) {
        this.repository = new ConsumerDeadLetterRepository(dataSource);
        this.injectedProducer = injectedProducer;
    }

    void handle(
        com.sun.net.httpserver.HttpExchange exchange,
        String path,
        ApiPrincipal principal
    ) throws Exception {
        if ("/api/v1/consumer-dead-letters".equals(path)) {
            if (!"GET".equals(exchange.getRequestMethod())) {
                throw new ReliabilityApiServer.MethodNotAllowedException("GET");
            }
            list(exchange);
            return;
        }

        Matcher matcher = ITEM_PATH.matcher(path);
        if (!matcher.matches()) {
            ReliabilityApiServer.sendError(
                exchange, 404, "NOT_FOUND", "The requested endpoint does not exist"
            );
            return;
        }

        long id = Long.parseLong(matcher.group(1));
        String action = matcher.group(2);

        if (action == null) {
            if (!"GET".equals(exchange.getRequestMethod())) {
                throw new ReliabilityApiServer.MethodNotAllowedException("GET");
            }
            show(exchange, id);
            return;
        }

        if (!"POST".equals(exchange.getRequestMethod())) {
            throw new ReliabilityApiServer.MethodNotAllowedException("POST");
        }
        JsonNode body = ReliabilityApiServer.readJson(exchange);
        String reason = ReliabilityApiServer.requiredText(body, "reason", 1000);
        // Always use the authenticated identity for audit fields; callers cannot
        // impersonate another operator through the request body.
        String operator = principal.subject();

        if ("replay".equals(action)) {
            replay(exchange, id, operator, reason);
        } else {
            skip(exchange, id, operator, reason);
        }
    }

    private void list(com.sun.net.httpserver.HttpExchange exchange)
        throws Exception {
        Map<String, String> query = ReliabilityApiServer.parseQuery(
            exchange.getRequestURI().getRawQuery()
        );
        int limit = ReliabilityApiServer.parseInteger(
            query.getOrDefault("limit", "50"), "limit"
        );
        int offset = ReliabilityApiServer.parseInteger(
            query.getOrDefault("offset", "0"), "offset"
        );
        if (limit < 1 || limit > 500) {
            throw new IllegalArgumentException("limit must be between 1 and 500");
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must not be negative");
        }

        ConsumerDeadLetter.Status status = null;
        String rawStatus = query.get("status");
        if (rawStatus != null && !rawStatus.isBlank()) {
            try {
                status = ConsumerDeadLetter.Status.valueOf(
                    rawStatus.trim().toUpperCase(java.util.Locale.ROOT)
                );
            } catch (IllegalArgumentException failure) {
                throw new IllegalArgumentException(
                    "status must be OPEN, REPLAYED or SKIPPED"
                );
            }
        }

        var rows = repository.list(status, limit, offset);
        var items = JSON.createArrayNode();
        for (ConsumerDeadLetter row : rows) {
            items.add(ConsumerDeadLetterCli.toJson(row));
        }
        var response = JSON.createObjectNode();
        response.put("statusFilter", status == null ? "ALL" : status.name());
        response.put("limit", limit);
        response.put("offset", offset);
        response.put("count", rows.size());
        response.set("items", items);
        ReliabilityApiServer.sendJson(exchange, 200, response);
    }

    private void show(com.sun.net.httpserver.HttpExchange exchange, long id)
        throws Exception {
        var row = repository.findById(id);
        if (row.isEmpty()) {
            ReliabilityApiServer.sendError(
                exchange, 404, "NOT_FOUND", "No consumer dead letter with id=" + id
            );
            return;
        }
        ReliabilityApiServer.sendJson(
            exchange, 200, ConsumerDeadLetterCli.toJson(row.get())
        );
    }

    private void replay(
        com.sun.net.httpserver.HttpExchange exchange,
        long id,
        String operator,
        String reason
    ) throws Exception {
        var outcome = new ConsumerDeadLetterService(
            repository, injectedProducer != null ? injectedProducer.get() : producer()
        ).replay(id, operator, reason);
        var response = JSON.createObjectNode();
        response.put("action", "REPLAYED");
        response.put("deadLetterId", id);
        response.put("operator", operator);
        response.put("consumerName", outcome.deadLetter().consumerName());
        response.put("topic", outcome.deadLetter().topic());
        response.put("partition", outcome.deadLetter().partitionId());
        response.put("publishedOffset", outcome.publishedOffset());
        response.put("statusUpdated", outcome.resolved());
        if (!outcome.resolved()) {
            response.put(
                "warning",
                "Dead letter was resolved concurrently after publish; "
                    + "inbox deduplication protects against duplicate effects"
            );
        }
        ReliabilityApiServer.sendJson(exchange, 200, response);
    }

    private void skip(
        com.sun.net.httpserver.HttpExchange exchange,
        long id,
        String operator,
        String reason
    ) throws Exception {
        var letter = new ConsumerDeadLetterService(repository, null)
            .skip(id, operator, reason);
        var response = JSON.createObjectNode();
        response.put("action", "SKIPPED");
        response.put("deadLetterId", id);
        response.put("operator", operator);
        response.put("consumerName", letter.consumerName());
        response.put("status", letter.status().name());
        response.put("resolutionOperator", letter.resolutionOperator());
        ReliabilityApiServer.sendJson(exchange, 200, response);
    }

    private synchronized KafkaProducer<String, String> producer() {
        if (producer == null) {
            Properties properties = new Properties();
            properties.put(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                Env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
            );
            properties.put(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName()
            );
            properties.put(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName()
            );
            properties.put(ProducerConfig.ACKS_CONFIG, "all");
            properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
            com.lyapunov.kafka.KafkaClientConfig.applySecurity(properties);
            producer = new KafkaProducer<>(properties);
        }
        return producer;
    }

    synchronized void close() {
        if (producer != null) {
            producer.close();
            producer = null;
        }
    }

    static ObjectNode commandJson(com.lyapunov.chaos.ChaosCommand command) {
        ObjectNode node = JSON.createObjectNode();
        node.put("id", command.id());
        node.put("fault", command.fault().name());
        node.put("durationMillis", command.durationMillis());
        node.put("requestedBy", command.requestedBy());
        node.put("createdAt", command.createdAt().toString());
        node.put("expiresAt", command.expiresAt().toString());
        return node;
    }
}
