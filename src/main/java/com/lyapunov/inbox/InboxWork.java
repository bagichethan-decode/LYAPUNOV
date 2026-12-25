package com.lyapunov.inbox;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Business database work that must use the supplied inbox transaction.
 *
 * <p>External side effects (HTTP, email, payments) cannot be part of this
 * transaction; record a durable intent here and invoke providers outside the
 * transaction with a deterministic idempotency key. See
 * {@code docs/INTEGRATING_YOUR_APPLICATION.md}.
 */
@FunctionalInterface
public interface InboxWork {
    void execute(Connection connection) throws SQLException;
}
