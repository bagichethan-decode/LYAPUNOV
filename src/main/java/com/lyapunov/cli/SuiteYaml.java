package com.lyapunov.cli;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.lyapunov.chaos.ChaosFault;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Parses and validates a shareable {@code lyapunov-suite.yaml} file into the
 * scenario definition JSON accepted by the workbench scenario API.
 *
 * <p>Suite format (flat, version-controllable):
 * <pre>{@code
 * name: broker-timeout-smoke
 * description: optional free text
 * events:
 *   - aggregateType: ORDER
 *     aggregateId: order-1
 *     eventType: ORDER_CREATED
 *     payload: {"orderId": "order-1"}
 * faults:
 *   - fault: BROKER_OUTAGE
 *     durationMillis: 3000
 * assertions:
 *   - no_missing_events
 * waitTimeoutMillis: 20000
 * }</pre>
 *
 * <p>Validation mirrors the ScenarioRunner bounds (1–50 events, at most one
 * fault, known fault/assertion names, wait/budget ranges) so malformed suites
 * fail locally in CI before any API call. The API remains authoritative.
 */
final class SuiteYaml {

    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());
    private static final ObjectMapper JSON = new ObjectMapper();

    private static final Set<String> ALLOWED_KEYS = Set.of(
        "name", "description", "events", "faults", "assertions", "waitTimeoutMillis"
    );
    private static final Set<String> ASSERTIONS = Set.of(
        "all_events_published",
        "no_missing_events",
        "no_duplicate_database_effects",
        "no_dead_letters",
        "aggregate_sequence_preserved"
    );
    private static final List<String> DEFAULT_ASSERTIONS = List.of(
        "no_missing_events", "no_duplicate_database_effects"
    );

    private SuiteYaml() {
    }

    record ParsedSuite(String name, String description, ObjectNode definition) {
    }

    static final class SuiteValidationException extends Exception {
        SuiteValidationException(String message) {
            super(message);
        }
    }

    static ParsedSuite parse(Path file) throws IOException, SuiteValidationException {
        JsonNode root;
        try {
            root = YAML.readTree(Files.readAllBytes(file));
        } catch (JsonProcessingException failure) {
            String detail = failure.getOriginalMessage();
            int newline = detail == null ? -1 : detail.indexOf('\n');
            if (newline >= 0) {
                detail = detail.substring(0, newline);
            }
            throw new SuiteValidationException(
                "invalid YAML in " + file.getFileName() + ": " + detail);
        }
        if (root == null || !root.isObject()) {
            throw new SuiteValidationException("suite root must be a YAML mapping");
        }

        Set<String> unknown = new LinkedHashSet<>();
        root.fieldNames().forEachRemaining(key -> {
            if (!ALLOWED_KEYS.contains(key)) {
                unknown.add(key);
            }
        });
        if (!unknown.isEmpty()) {
            throw new SuiteValidationException("unknown top-level key(s): "
                + unknown + " (allowed: " + ALLOWED_KEYS + ")");
        }

        String name = optionalText(root, "name", 255);
        if (name == null) {
            name = defaultName(file);
        }
        String description = optionalText(root, "description", 1024);
        if (description == null) {
            description = "";
        }

        ObjectNode definition = JSON.createObjectNode();
        definition.set("events", parseEvents(root.get("events")));
        definition.set("faults", parseFaults(root.get("faults")));
        definition.set("assertions", parseAssertions(root.get("assertions")));
        JsonNode wait = root.get("waitTimeoutMillis");
        if (wait != null && !wait.isNull()) {
            long waitMillis = integral(wait, "waitTimeoutMillis");
            if (waitMillis < 100 || waitMillis > 60_000) {
                throw new SuiteValidationException(
                    "waitTimeoutMillis must be between 100 and 60000");
            }
            definition.put("waitTimeoutMillis", waitMillis);
        }
        return new ParsedSuite(name, description, definition);
    }

    private static String defaultName(Path file) {
        String fileName = file.getFileName().toString();
        int dot = fileName.lastIndexOf('.');
        return dot > 0 ? fileName.substring(0, dot) : fileName;
    }

    private static String optionalText(JsonNode root, String field, int max)
        throws SuiteValidationException {
        JsonNode value = root.get(field);
        if (value == null || value.isNull()) {
            return null;
        }
        if (!value.isTextual() || value.asText().isBlank()) {
            throw new SuiteValidationException(field + " must be a non-blank string");
        }
        String text = value.asText().trim();
        if (text.length() > max) {
            throw new SuiteValidationException(field + " exceeds " + max + " characters");
        }
        return text;
    }

    private static ArrayNode parseEvents(JsonNode eventsNode)
        throws SuiteValidationException {
        if (eventsNode == null || !eventsNode.isArray()
            || eventsNode.isEmpty() || eventsNode.size() > 50) {
            throw new SuiteValidationException(
                "events must be an array with 1 to 50 items");
        }
        ArrayNode events = JSON.createArrayNode();
        for (JsonNode item : eventsNode) {
            if (!item.isObject()) {
                throw new SuiteValidationException("each event must be a mapping");
            }
            JsonNode payload = item.get("payload");
            if (payload == null || payload.isNull()) {
                throw new SuiteValidationException("each event requires a payload");
            }
            ObjectNode event = events.addObject();
            event.put("aggregateType", requiredText(item, "aggregateType"));
            event.put("aggregateId", requiredText(item, "aggregateId"));
            event.put("eventType", requiredText(item, "eventType"));
            event.set("payload", payload);
        }
        return events;
    }

    private static String requiredText(JsonNode item, String field)
        throws SuiteValidationException {
        JsonNode value = item.get(field);
        if (value == null || !value.isTextual() || value.asText().isBlank()) {
            throw new SuiteValidationException(
                "each event requires a non-blank " + field);
        }
        String text = value.asText().trim();
        if (text.length() > 255) {
            throw new SuiteValidationException(field + " exceeds 255 characters");
        }
        return text;
    }

    private static ArrayNode parseFaults(JsonNode faultsNode)
        throws SuiteValidationException {
        ArrayNode faults = JSON.createArrayNode();
        if (faultsNode == null || faultsNode.isNull()) {
            return faults;
        }
        if (!faultsNode.isArray() || faultsNode.size() > 1) {
            throw new SuiteValidationException(
                "faults must be an array with at most one item");
        }
        for (JsonNode faultNode : faultsNode) {
            if (!faultNode.isObject()) {
                throw new SuiteValidationException("each fault must be a mapping");
            }
            String raw = requiredText(faultNode, "fault");
            ChaosFault parsedFault;
            try {
                parsedFault = ChaosFault.parse(raw);
            } catch (IllegalArgumentException unknown) {
                throw new SuiteValidationException("Unknown chaos fault: " + raw);
            }
            if (parsedFault == ChaosFault.NONE) {
                throw new SuiteValidationException("fault must not be NONE");
            }
            long duration = integral(
                faultNode.get("durationMillis"), "faults.durationMillis");
            if (duration < 1 || duration > 3_600_000) {
                throw new SuiteValidationException(
                    "faults.durationMillis must be between 1 and 3600000");
            }
            ObjectNode fault = faults.addObject();
            fault.put("fault", parsedFault.name());
            fault.put("durationMillis", duration);
        }
        return faults;
    }

    private static ArrayNode parseAssertions(JsonNode assertionsNode)
        throws SuiteValidationException {
        List<String> assertions = new ArrayList<>();
        if (assertionsNode != null && !assertionsNode.isNull()) {
            if (!assertionsNode.isArray()) {
                throw new SuiteValidationException("assertions must be an array of strings");
            }
            for (JsonNode item : assertionsNode) {
                if (!item.isTextual() || item.asText().isBlank()) {
                    throw new SuiteValidationException(
                        "assertions must be non-blank strings");
                }
                String assertion = item.asText().trim().toLowerCase(Locale.ROOT);
                if (assertion.startsWith("max_recovery_ms:")) {
                    long budget;
                    try {
                        budget = Long.parseLong(
                            assertion.substring("max_recovery_ms:".length()));
                    } catch (NumberFormatException notANumber) {
                        throw new SuiteValidationException(
                            "max_recovery_ms requires an integer millisecond budget");
                    }
                    if (budget < 1 || budget > 60_000) {
                        throw new SuiteValidationException(
                            "max_recovery_ms budget must be between 1 and 60000");
                    }
                    assertions.add(assertion);
                } else if (ASSERTIONS.contains(assertion)) {
                    assertions.add(assertion);
                } else {
                    throw new SuiteValidationException(
                        "unknown assertion: " + assertion);
                }
            }
        }
        if (assertions.isEmpty()) {
            assertions.addAll(DEFAULT_ASSERTIONS);
        }
        ArrayNode result = JSON.createArrayNode();
        assertions.forEach(result::add);
        return result;
    }

    private static long integral(JsonNode value, String field)
        throws SuiteValidationException {
        if (value == null || !value.isIntegralNumber()) {
            throw new SuiteValidationException(field + " must be an integer");
        }
        return value.asLong();
    }
}
