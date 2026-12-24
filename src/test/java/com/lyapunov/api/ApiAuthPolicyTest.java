package com.lyapunov.api;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

class ApiAuthPolicyTest {

    /**
     * Runs the policy against a real JDK HttpExchange so header parsing matches runtime behavior.
     */
    private static void withExchange(
        String authorization,
        String apiKey,
        Consumer<HttpExchange> assertion
    ) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/auth", exchange -> {
            try {
                assertion.accept(exchange);
                exchange.sendResponseHeaders(200, -1);
            } catch (Throwable thrown) {
                failure.set(thrown);
                exchange.sendResponseHeaders(200, -1);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/auth"))
                .timeout(Duration.ofSeconds(5));
            if (authorization != null) {
                builder.header("Authorization", authorization);
            }
            if (apiKey != null) {
                builder.header("X-API-Key", apiKey);
            }
            HttpResponse<Void> response = HttpClient.newHttpClient()
                .send(builder.GET().build(), HttpResponse.BodyHandlers.discarding());
            assertEquals(200, response.statusCode());
            if (failure.get() != null) {
                if (failure.get() instanceof AssertionError error) {
                    throw error;
                }
                throw new IllegalStateException(failure.get());
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void bearerTokenWithRequiredRoleIsAuthorized() throws Exception {
        ApiAuthPolicy policy = ApiAuthPolicy.of(
            "secret-token:operator:events:write,events:read"
        );

        withExchange("Bearer secret-token", null, exchange -> {
            ApiPrincipal principal = policy.authorize(exchange, ApiAuthPolicy.EVENTS_WRITE);
            assertEquals("operator", principal.subject());
            assertTrue(principal.has(ApiAuthPolicy.EVENTS_WRITE));
        });
    }

    @Test
    void apiKeyHeaderIsAuthorized() throws Exception {
        ApiAuthPolicy policy = ApiAuthPolicy.of(
            "key-123:auditor:events:read,metrics:read"
        );

        withExchange(null, "key-123", exchange -> {
            ApiPrincipal principal = policy.authorize(exchange, ApiAuthPolicy.EVENTS_READ);
            assertEquals("auditor", principal.subject());
        });
    }

    @Test
    void missingTokenReturnsUnauthorized() throws Exception {
        ApiAuthPolicy policy = ApiAuthPolicy.of("secret-token:op:events:write");

        withExchange(null, null, exchange -> {
            ApiAuthException failure = assertThrows(ApiAuthException.class,
                () -> policy.authorize(exchange, ApiAuthPolicy.EVENTS_WRITE));
            assertEquals(401, failure.status());
            assertEquals("UNAUTHORIZED", failure.code());
        });
    }

    @Test
    void invalidTokenReturnsUnauthorized() throws Exception {
        ApiAuthPolicy policy = ApiAuthPolicy.of("secret-token:op:events:write");

        withExchange("Bearer wrong", null, exchange -> {
            ApiAuthException failure = assertThrows(ApiAuthException.class,
                () -> policy.authorize(exchange, ApiAuthPolicy.EVENTS_WRITE));
            assertEquals(401, failure.status());
        });
    }

    @Test
    void insufficientRoleReturnsForbidden() throws Exception {
        ApiAuthPolicy policy = ApiAuthPolicy.of("secret-token:reader:events:read");

        withExchange("Bearer secret-token", null, exchange -> {
            ApiAuthException failure = assertThrows(ApiAuthException.class,
                () -> policy.authorize(exchange, ApiAuthPolicy.CHAOS_CONTROL));
            assertEquals(403, failure.status());
            assertEquals("FORBIDDEN", failure.code());
        });
    }

    @Test
    void conflictingBearerAndApiKeyAreRejected() throws Exception {
        ApiAuthPolicy policy = ApiAuthPolicy.of(
            "token-a:op-a:events:write", "token-b:op-b:events:write"
        );

        withExchange("Bearer token-a", "token-b", exchange -> {
            ApiAuthException failure = assertThrows(ApiAuthException.class,
                () -> policy.authorize(exchange, ApiAuthPolicy.EVENTS_WRITE));
            assertEquals(401, failure.status());
        });
    }

    @Test
    void matchingBearerAndApiKeyAreAccepted() throws Exception {
        ApiAuthPolicy policy = ApiAuthPolicy.of("token-a:op-a:events:write");

        withExchange("Bearer token-a", "token-a", exchange ->
            assertEquals("op-a", policy.authorize(exchange, ApiAuthPolicy.EVENTS_WRITE).subject())
        );
    }

    @Test
    void unsupportedAuthorizationSchemeIsRejected() throws Exception {
        ApiAuthPolicy policy = ApiAuthPolicy.of("secret-token:op:events:write");

        withExchange("Basic c2VjcmV0", null, exchange -> {
            ApiAuthException failure = assertThrows(ApiAuthException.class,
                () -> policy.authorize(exchange, ApiAuthPolicy.EVENTS_WRITE));
            assertEquals(401, failure.status());
        });
    }

    @Test
    void rejectsInvalidTokenSpecifications() {
        assertThrows(IllegalArgumentException.class, () -> ApiAuthPolicy.of("no-colons"));
        assertThrows(IllegalArgumentException.class,
            () -> ApiAuthPolicy.of("tok:op:not-a-role"));
        assertThrows(IllegalArgumentException.class,
            () -> ApiAuthPolicy.of("tok:op:events:read", "tok:other:events:read"));
        assertThrows(IllegalStateException.class, ApiAuthPolicy::of);
    }

    @Test
    void openPolicyIsExplicitlyMarkedDisabled() throws Exception {
        ApiAuthPolicy open = ApiAuthPolicy.open();
        assertTrue(open.isAuthDisabled());
        assertEquals(0, open.tokenCount());

        withExchange(null, null, exchange ->
            assertEquals("local-demo",
                open.authorize(exchange, ApiAuthPolicy.EVENTS_WRITE).subject())
        );
    }
}
