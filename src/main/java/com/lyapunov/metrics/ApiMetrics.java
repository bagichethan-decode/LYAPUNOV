package com.lyapunov.metrics;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * In-process HTTP API metrics. Counters are monotonic for the process lifetime;
 * export them as Prometheus counters (rates computed by Prometheus).
 */
public final class ApiMetrics {

    private final LongAdder authFailures = new LongAdder();
    private final ConcurrentHashMap<String, LongAdder> requestCounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, LongAdder> requestDurationMillis = new ConcurrentHashMap<>();
    private final LongAdder requestDurationOverflows = new LongAdder();

    private static final long[] BUCKETS_MS = {
        5, 10, 25, 50, 100, 250, 500, 1000, 2000, 5000, 10000
    };

    public void record(String method, String route, int status, long durationMillis) {
        String statusClass = statusClass(status);
        requestCounts.computeIfAbsent(key(method, route, statusClass), k -> new LongAdder()).increment();
        requestDurationMillis.computeIfAbsent(durationKey(route), k -> new LongAdder())
            .add(Math.max(0, durationMillis));
        for (long bucket : BUCKETS_MS) {
            if (durationMillis <= bucket) {
                requestCounts.computeIfAbsent(bucketKey(route, bucket), k -> new LongAdder()).increment();
            }
        }
        requestCounts.computeIfAbsent(bucketKey(route, Long.MAX_VALUE), k -> new LongAdder()).increment();
        requestCounts.computeIfAbsent(countKey(route), k -> new LongAdder()).increment();
    }

    public void recordAuthFailure() {
        authFailures.increment();
    }

    public long authFailures() {
        return authFailures.sum();
    }

    public String renderPrometheus() {
        StringBuilder out = new StringBuilder(1024);
        append(out, "lyapunov_api_auth_failures_total",
            "Total authentication or authorization failures on the Reliability API.", "counter");
        out.append("lyapunov_api_auth_failures_total ").append(authFailures()).append('\n');

        append(out, "lyapunov_api_requests_total",
            "Total Reliability API requests by method, route and status class.", "counter");
        requestCounts.entrySet().stream()
            .filter(e -> e.getKey().startsWith("count|") || e.getKey().startsWith("status|"))
            .sorted(java.util.Map.Entry.comparingByKey())
            .forEach(e -> {
                if (e.getKey().startsWith("status|")) {
                    String[] parts = e.getKey().split("\\|", 4);
                    out.append("lyapunov_api_requests_total{method=\"")
                        .append(escape(parts[1])).append("\",route=\"")
                        .append(escape(parts[2])).append("\",status_class=\"")
                        .append(escape(parts[3])).append("\"} ")
                        .append(e.getValue().sum()).append('\n');
                }
            });

        // Duration histogram buckets (Prometheus text format)
        append(out, "lyapunov_api_request_duration_seconds_bucket",
            "Reliability API request duration histogram buckets.", "histogram");
        requestCounts.entrySet().stream()
            .filter(e -> e.getKey().startsWith("bucket|"))
            .sorted(java.util.Map.Entry.comparingByKey())
            .forEach(e -> {
                String[] parts = e.getKey().split("\\|", 3);
                String route = parts[1];
                String le = parts[2];
                String leValue = "Inf".equals(le) ? "+Inf" : String.format(java.util.Locale.ROOT, "%.3f", Long.parseLong(le) / 1000.0d);
                out.append("lyapunov_api_request_duration_seconds_bucket{route=\"")
                    .append(escape(route)).append("\",le=\"").append(leValue).append("\"} ")
                    .append(e.getValue().sum()).append('\n');
            });
        append(out, "lyapunov_api_request_duration_seconds_sum",
            "Total Reliability API request duration seconds.", "counter");
        append(out, "lyapunov_api_request_duration_seconds_count",
            "Total Reliability API request count for duration histogram.", "counter");
        requestDurationMillis.entrySet().stream()
            .sorted(java.util.Map.Entry.comparingByKey())
            .forEach(e -> {
                String route = e.getKey().substring("duration|".length());
                long sumMs = e.getValue().sum();
                long count = requestCounts.getOrDefault(countKey(route), new LongAdder()).sum();
                out.append("lyapunov_api_request_duration_seconds_sum{route=\"")
                    .append(escape(route)).append("\"} ")
                    .append(String.format(java.util.Locale.ROOT, "%.3f", sumMs / 1000.0d)).append('\n');
                out.append("lyapunov_api_request_duration_seconds_count{route=\"")
                    .append(escape(route)).append("\"} ").append(count).append('\n');
            });

        return out.toString();
    }

    private static void append(StringBuilder out, String name, String help, String type) {
        out.append("# HELP ").append(name).append(' ').append(help).append('\n');
        out.append("# TYPE ").append(name).append(' ').append(type).append('\n');
    }

    private static String statusClass(int status) {
        if (status >= 500) return "5xx";
        if (status >= 400) return "4xx";
        if (status >= 300) return "3xx";
        if (status >= 200) return "2xx";
        return "1xx";
    }

    private static String key(String method, String route, String statusClass) {
        return "status|" + method + "|" + route + "|" + statusClass;
    }

    private static String countKey(String route) { return "count|" + route; }
    private static String durationKey(String route) { return "duration|" + route; }
    private static String bucketKey(String route, long bucketMs) {
        return "bucket|" + route + "|" + (bucketMs == Long.MAX_VALUE ? "Inf" : Long.toString(bucketMs));
    }

    private static String escape(String value) {
        if (value == null) return "";
        return value.replace("\\", "\\\\").replace("\n", "\\n").replace("\"", "\\\"");
    }
}
