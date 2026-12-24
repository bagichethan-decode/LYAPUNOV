package com.lyapunov.api;

import java.util.Set;

/**
 * Authenticated REST API caller with its granted authorization scopes.
 *
 * @param subject stable operator identity for audit records
 * @param roles granted role names
 */
public record ApiPrincipal(String subject, Set<String> roles) {
    public ApiPrincipal {
        if (subject == null || subject.isBlank()) {
            throw new IllegalArgumentException("subject must not be blank");
        }
        roles = Set.copyOf(java.util.Objects.requireNonNull(roles, "roles must not be null"));
    }

    /**
     * @param role required authorization scope
     * @return true if this principal holds the role
     */
    public boolean has(String role) {
        return roles.contains(role);
    }
}
