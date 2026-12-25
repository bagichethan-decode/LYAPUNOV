package com.lyapunov.metrics;

/**
 * One PostgreSQL streaming replication client observed on the primary.
 *
 * @param applicationName standby application_name
 * @param state pg_stat_replication state (streaming, catchup, ...)
 * @param lagSeconds replay/flush/write lag in seconds, or 0 when unknown
 */
public record ReplicationSample(
    String applicationName,
    String state,
    double lagSeconds
) {
    public ReplicationSample {
        if (applicationName == null || applicationName.isBlank()) {
            applicationName = "unknown";
        }
        if (state == null || state.isBlank()) {
            state = "unknown";
        }
        if (lagSeconds < 0 || Double.isNaN(lagSeconds)) {
            lagSeconds = 0;
        }
    }
}
