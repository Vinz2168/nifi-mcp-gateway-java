package io.vlombardo.nifi.mcp.gateway;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.nifi.logging.ComponentLog;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Writes one structured JSON line to this reporting task's own NiFi log, at INFO level, for every
 * MCP tool call - name, redacted arguments, outcome ({@code ok}/{@code dry_run}/{@code error}),
 * and timestamp. One instance is created per {@link McpGatewayReportingTask#onScheduled}, seeded
 * from the {@code Enable Audit Log} property, and shared by every tool registered in
 * {@link McpToolRegistrar}.
 *
 * <p>Logging via {@link ComponentLog} (rather than a bespoke file) reuses NiFi's own log
 * configuration and rotation instead of introducing a second logging setup to manage.
 *
 * <p>Argument values under keys that look like secrets (password, token, credential, key, auth -
 * NiFi processor/controller-service {@code properties} maps routinely carry these) are redacted
 * before they ever reach the log.
 */
final class AuditLog {

    private static final Pattern SENSITIVE_KEY =
            Pattern.compile("password|secret|token|credential|key|auth", Pattern.CASE_INSENSITIVE);
    private static final String REDACTED = "***REDACTED***";

    private final ComponentLog logger;
    private final ObjectMapper jacksonMapper;
    private final boolean enabled;

    AuditLog(final ComponentLog logger, final ObjectMapper jacksonMapper, final boolean enabled) {
        this.logger = logger;
        this.jacksonMapper = jacksonMapper;
        this.enabled = enabled;
    }

    void logCall(final String tool, final Map<String, Object> arguments, final String outcome, final String error) {
        if (!enabled) {
            return;
        }
        final Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("ts", Instant.now().toString());
        entry.put("tool", tool);
        entry.put("arguments", redact(arguments));
        entry.put("outcome", outcome);
        if (error != null) {
            entry.put("error", error);
        }
        try {
            logger.info(jacksonMapper.writeValueAsString(entry));
        } catch (final Exception e) {
            logger.warn("Failed to write audit log entry for tool '" + tool + "'", e);
        }
    }

    private static Object redact(final Object value) {
        if (value instanceof Map<?, ?> map) {
            final Map<String, Object> result = new LinkedHashMap<>();
            for (final Map.Entry<?, ?> e : map.entrySet()) {
                final String key = String.valueOf(e.getKey());
                result.put(key, SENSITIVE_KEY.matcher(key).find() ? REDACTED : redact(e.getValue()));
            }
            return result;
        }
        if (value instanceof Iterable<?> iterable) {
            final List<Object> result = new ArrayList<>();
            for (final Object element : iterable) {
                result.add(redact(element));
            }
            return result;
        }
        return value;
    }
}
