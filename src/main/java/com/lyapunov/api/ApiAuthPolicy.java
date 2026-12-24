package com.lyapunov.api;

import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Token-based authentication and role-based authorization for the Reliability REST API.
 *
 * <p>Tokens are supplied through {@code LYAPUNOV_API_TOKENS} or
 * {@code LYAPUNOV_API_TOKEN_FILE}. Each entry has the form
 * {@code <token>:<subject>:<role>[,<role>...]}; multiple entries are separated
 * by semicolons (or newlines in a file). Recognized roles are:
 * {@code events:write}, {@code events:read}, {@code workers:read},
 * {@code chaos:control}, {@code dlq:operator}, {@code metrics:read}.
 *
 * <p>Callers present a token either as {@code Authorization: Bearer <token>}
 * or {@code X-API-Key: <token>}. By default the policy fails closed: a server
 * started without tokens refuses to start unless
 * {@code LYAPUNOV_API_AUTH_DISABLED=true} is explicitly set for local demo use.
 */
public final class ApiAuthPolicy {

    public static final String EVENTS_WRITE = "events:write";
    public static final String EVENTS_READ = "events:read";
    public static final String WORKERS_READ = "workers:read";
    public static final String CHAOS_CONTROL = "chaos:control";
    public static final String DLQ_OPERATOR = "dlq:operator";
    public static final String METRICS_READ = "metrics:read";

    private static final Set<String> KNOWN_ROLES = Set.of(
        EVENTS_WRITE, EVENTS_READ, WORKERS_READ,
        CHAOS_CONTROL, DLQ_OPERATOR, METRICS_READ
    );

    private final Map<String, ApiPrincipal> principals;
    private final boolean authDisabled;

    private ApiAuthPolicy(Map<String, ApiPrincipal> principals, boolean authDisabled) {
        this.principals = Map.copyOf(principals);
        this.authDisabled = authDisabled;
        if (!authDisabled && this.principals.isEmpty()) {
            throw new IllegalStateException(
                "API authentication requires LYAPUNOV_API_TOKENS or LYAPUNOV_API_TOKEN_FILE; "
                    + "set LYAPUNOV_API_AUTH_DISABLED=true only for local demo use"
            );
        }
    }

    /**
     * @return a permissive policy intended only for isolated tests and local demos
     */
    public static ApiAuthPolicy open() {
        return new ApiAuthPolicy(Map.of(), true);
    }

    /**
     * @param entries token specifications in {@code token:subject:roles} form
     * @return strict policy containing the supplied tokens
     */
    public static ApiAuthPolicy of(String... entries) {
        Map<String, ApiPrincipal> parsed = new LinkedHashMap<>();
        for (String entry : entries) {
            parseEntry(entry, parsed);
        }
        return new ApiAuthPolicy(parsed, false);
    }

    /**
     * Builds the policy from environment configuration. Fails closed unless
     * {@code LYAPUNOV_API_AUTH_DISABLED=true} is explicitly configured.
     *
     * @return configured authentication policy
     */
    public static ApiAuthPolicy fromEnvironment() {
        String disabled = System.getenv("LYAPUNOV_API_AUTH_DISABLED");
        if ("true".equalsIgnoreCase(disabled)) {
            return open();
        }

        Map<String, ApiPrincipal> parsed = new LinkedHashMap<>();
        String inline = System.getenv("LYAPUNOV_API_TOKENS");
        if (inline != null && !inline.isBlank()) {
            for (String entry : inline.split("[;\\r\\n]+")) {
                if (!entry.isBlank()) {
                    parseEntry(entry.trim(), parsed);
                }
            }
        }

        String tokenFile = System.getenv("LYAPUNOV_API_TOKEN_FILE");
        if (tokenFile != null && !tokenFile.isBlank()) {
            try {
                for (String line : Files.readAllLines(Path.of(tokenFile), StandardCharsets.UTF_8)) {
                    String trimmed = line.trim();
                    if (!trimmed.isEmpty() && !trimmed.startsWith("#")) {
                        parseEntry(trimmed, parsed);
                    }
                }
            } catch (IOException failure) {
                throw new IllegalStateException(
                    "Could not read LYAPUNOV_API_TOKEN_FILE: " + tokenFile, failure
                );
            }
        }

        return new ApiAuthPolicy(parsed, false);
    }

    /**
     * @return true when authentication is explicitly disabled
     */
    public boolean isAuthDisabled() {
        return authDisabled;
    }

    /**
     * @return number of configured tokens (zero in open mode)
     */
    public int tokenCount() {
        return principals.size();
    }

    /**
     * Authenticates the exchange and enforces the required role.
     *
     * @param exchange HTTP request
     * @param requiredRole authorization scope required by the route
     * @return authenticated principal
     */
    public ApiPrincipal authorize(HttpExchange exchange, String requiredRole) {
        if (authDisabled) {
            return new ApiPrincipal("local-demo", KNOWN_ROLES);
        }

        String bearer = bearerToken(exchange.getRequestHeaders().getFirst("Authorization"));
        String apiKey = exchange.getRequestHeaders().getFirst("X-API-Key");
        if (apiKey != null) {
            apiKey = apiKey.trim();
        }

        String presented;
        if (bearer != null && apiKey != null && !apiKey.isEmpty() && !constantTimeEquals(bearer, apiKey)) {
            throw new ApiAuthException(401, "UNAUTHORIZED",
                "Conflicting Bearer and X-API-Key credentials");
        }
        presented = bearer != null ? bearer : apiKey;

        if (presented == null || presented.isEmpty()) {
            throw new ApiAuthException(401, "UNAUTHORIZED",
                "Missing API token; send Authorization: Bearer <token> or X-API-Key");
        }

        ApiPrincipal matched = null;
        for (Map.Entry<String, ApiPrincipal> candidate : principals.entrySet()) {
            if (constantTimeEquals(candidate.getKey(), presented)) {
                matched = candidate.getValue();
            }
        }
        if (matched == null) {
            throw new ApiAuthException(401, "UNAUTHORIZED", "Invalid API token");
        }
        if (!matched.has(requiredRole)) {
            throw new ApiAuthException(403, "FORBIDDEN",
                "Token is not authorized for scope " + requiredRole);
        }
        return matched;
    }

    private static String bearerToken(String authorization) {
        if (authorization == null) {
            return null;
        }
        String trimmed = authorization.trim();
        if (trimmed.regionMatches(true, 0, "Bearer ", 0, 7)) {
            String token = trimmed.substring(7).trim();
            return token.isEmpty() ? null : token;
        }
        throw new ApiAuthException(401, "UNAUTHORIZED",
            "Unsupported Authorization scheme; use Bearer <token>");
    }

    private static boolean constantTimeEquals(String expected, String presented) {
        byte[] expectedBytes = expected.getBytes(StandardCharsets.UTF_8);
        byte[] presentedBytes = presented.getBytes(StandardCharsets.UTF_8);
        return MessageDigest.isEqual(expectedBytes, presentedBytes);
    }

    private static void parseEntry(String entry, Map<String, ApiPrincipal> target) {
        String[] fields = entry.split(":", 3);
        if (fields.length != 3) {
            throw new IllegalArgumentException(
                "Invalid API token entry; expected <token>:<subject>:<role>[,<role>...]"
            );
        }
        String token = fields[0].trim();
        String subject = fields[1].trim();
        if (token.isEmpty() || subject.isEmpty()) {
            throw new IllegalArgumentException("API token and subject must not be blank");
        }
        if (target.containsKey(token)) {
            throw new IllegalArgumentException("Duplicate API token configured");
        }

        Set<String> roles = new HashSet<>();
        for (String rawRole : fields[2].split(",")) {
            String role = rawRole.trim().toLowerCase(Locale.ROOT);
            if (!KNOWN_ROLES.contains(role)) {
                throw new IllegalArgumentException("Unknown API role: " + rawRole.trim());
            }
            roles.add(role);
        }
        if (roles.isEmpty()) {
            throw new IllegalArgumentException("API token must grant at least one role");
        }

        target.put(token, new ApiPrincipal(subject, Collections.unmodifiableSet(roles)));
    }
}
