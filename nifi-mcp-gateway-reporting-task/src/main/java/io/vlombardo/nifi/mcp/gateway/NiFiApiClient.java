package io.vlombardo.nifi.mcp.gateway;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Client for NiFi's own REST API, authenticated via mTLS (an {@code SSLContext} built from an
 * existing SSLContextProvider controller service). Endpoint paths, request bodies and composite
 * (multi-call) operations are ported 1:1 from the working Python implementation in
 * {@code ../NiFi-MCP-Server-cloudera/src/nifi_mcp_server/client.py}, just translated to Java -
 * they are not re-derived from the NiFi REST API docs from scratch.
 *
 * <p>Authorization is entirely delegated to NiFi itself: whatever access policies are granted to
 * the identity (DN) of the client certificate presented here are what this class can and cannot
 * do. There is no elevated/internal access path.
 */
public class NiFiApiClient {

    private final String baseUrl;
    private final HttpClient httpClient;
    private final ObjectMapper mapper;

    public NiFiApiClient(final String baseUrl, final SSLContext sslContext, final ObjectMapper mapper) {
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.mapper = mapper;
        // sslContext is null for an unsecured http:// NiFi: the JDK default is used (and unused).
        final HttpClient.Builder builder = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10));
        if (sslContext != null) {
            builder.sslContext(sslContext);
        }
        this.httpClient = builder.build();
    }

    // ===== Read-only: core =====

    public JsonNode getVersionInfo() throws IOException, InterruptedException {
        return get("flow/about", null);
    }

    /** Mirrors NiFiClient.get_version_tuple()/is_nifi_2x() - parses "2.9.0" style strings. */
    public int[] getVersionTuple() {
        try {
            final String version = getVersionInfo().path("about").path("version").asText("1.0.0");
            final String[] parts = version.split("\\.");
            final int major = parts.length > 0 ? parseIntSafe(parts[0], 1) : 1;
            final int minor = parts.length > 1 ? parseIntSafe(parts[1], 0) : 0;
            final int patch = parts.length > 2 ? parseIntSafe(parts[2], 0) : 0;
            return new int[]{major, minor, patch};
        } catch (Exception e) {
            return new int[]{1, 0, 0};
        }
    }

    private static int parseIntSafe(final String s, final int fallback) {
        try {
            return Integer.parseInt(s.replaceAll("[^0-9].*$", ""));
        } catch (Exception e) {
            return fallback;
        }
    }

    public JsonNode getRootProcessGroup() throws IOException, InterruptedException {
        return get("flow/process-groups/root", null);
    }

    public JsonNode getProcessGroup(final String pgId) throws IOException, InterruptedException {
        return get("flow/process-groups/" + pgId, null);
    }

    public JsonNode listProcessors(final String pgId) throws IOException, InterruptedException {
        return get("process-groups/" + pgId + "/processors", null);
    }

    public JsonNode listConnections(final String pgId) throws IOException, InterruptedException {
        return get("process-groups/" + pgId + "/connections", null);
    }

    public JsonNode getProcessor(final String processorId) throws IOException, InterruptedException {
        return get("processors/" + processorId, null);
    }

    public JsonNode getBulletins(final Long afterMs) throws IOException, InterruptedException {
        final Map<String, String> params = afterMs == null ? null : Map.of("after", String.valueOf(afterMs));
        return get("flow/bulletin-board", params);
    }

    public JsonNode listParameterContexts() throws IOException, InterruptedException {
        return get("flow/parameter-contexts", null);
    }

    public JsonNode getParameterContext(final String contextId) throws IOException, InterruptedException {
        return get("parameter-contexts/" + contextId, null);
    }

    public JsonNode getControllerServices(final String pgId) throws IOException, InterruptedException {
        if (pgId == null || pgId.isBlank()) {
            return get("flow/controller/controller-services", null);
        }
        return get("flow/process-groups/" + pgId + "/controller-services", null);
    }

    public JsonNode getControllerService(final String serviceId) throws IOException, InterruptedException {
        return get("controller-services/" + serviceId, null);
    }

    public JsonNode getProcessorTypes() throws IOException, InterruptedException {
        return get("flow/processor-types", null);
    }

    public JsonNode searchFlow(final String query) throws IOException, InterruptedException {
        return get("flow/search-results", Map.of("q", query));
    }

    public JsonNode getConnection(final String connectionId) throws IOException, InterruptedException {
        return get("connections/" + connectionId, null);
    }

    public JsonNode getInputPorts(final String pgId) throws IOException, InterruptedException {
        return get("process-groups/" + pgId + "/input-ports", null);
    }

    public JsonNode getOutputPorts(final String pgId) throws IOException, InterruptedException {
        return get("process-groups/" + pgId + "/output-ports", null);
    }

    // ===== Read-only: derived / composite =====

    public String getProcessorState(final String processorId) throws IOException, InterruptedException {
        return getProcessor(processorId).path("component").path("state").asText(null);
    }

    public Map<String, Long> getConnectionQueueSize(final String connectionId) throws IOException, InterruptedException {
        final JsonNode snapshot = getConnection(connectionId).path("status").path("aggregateSnapshot");
        final Map<String, Long> result = new LinkedHashMap<>();
        result.put("flowFilesQueued", snapshot.path("flowFilesQueued").asLong(0));
        result.put("bytesQueued", snapshot.path("bytesQueued").asLong(0));
        return result;
    }

    /** Mirrors NiFiClient.get_process_group_summary(). */
    public JsonNode getFlowSummary(final String pgId) throws IOException, InterruptedException {
        final JsonNode pg = getProcessGroup(pgId);
        final JsonNode flow = pg.path("processGroupFlow").path("flow");
        final JsonNode processors = flow.path("processors");
        final JsonNode connections = flow.path("connections");

        final Map<String, Integer> stateCounts = new LinkedHashMap<>();
        for (final JsonNode proc : processors) {
            final String state = proc.path("component").path("state").asText("UNKNOWN");
            stateCounts.merge(state, 1, Integer::sum);
        }

        long totalQueued = 0L;
        long totalBytes = 0L;
        for (final JsonNode conn : connections) {
            final JsonNode snapshot = conn.path("status").path("aggregateSnapshot");
            totalQueued += snapshot.path("flowFilesQueued").asLong(0);
            totalBytes += snapshot.path("bytesQueued").asLong(0);
        }

        final ObjectNode result = mapper.createObjectNode();
        result.put("processorCount", processors.size());
        final ObjectNode states = result.putObject("processorStates");
        stateCounts.forEach(states::put);
        result.put("connectionCount", connections.size());
        result.put("totalFlowFilesQueued", totalQueued);
        result.put("totalBytesQueued", totalBytes);
        return result;
    }

    /** Mirrors NiFiClient.find_controller_services_by_type(). */
    public List<JsonNode> findControllerServicesByType(final String pgId, final String serviceType) throws IOException, InterruptedException {
        final JsonNode services = getControllerServices(pgId).path("controllerServices");
        return services.findValues("component").stream()
                .filter(c -> serviceType.equals(c.path("type").asText()))
                .map(c -> {
                    // Re-find the enclosing service entry so callers still get id/revision/component.
                    for (final JsonNode svc : services) {
                        if (svc.path("component") == c) {
                            return svc;
                        }
                    }
                    return c;
                })
                .toList();
    }

    /** Mirrors NiFiClient.get_flow_health_status(). */
    public Map<String, Object> getFlowHealthStatus(final String pgId) throws IOException, InterruptedException {
        final Map<String, Object> processorsHealth = new LinkedHashMap<>();
        processorsHealth.put("total", 0);
        processorsHealth.put("running", 0);
        processorsHealth.put("stopped", 0);
        processorsHealth.put("invalid", 0);
        processorsHealth.put("disabled", 0);

        final Map<String, Object> servicesHealth = new LinkedHashMap<>();
        servicesHealth.put("total", 0);
        servicesHealth.put("enabled", 0);
        servicesHealth.put("disabled", 0);
        servicesHealth.put("invalid", 0);

        final Map<String, Object> connectionsHealth = new LinkedHashMap<>();
        connectionsHealth.put("total", 0);
        connectionsHealth.put("with_queued_data", 0);
        connectionsHealth.put("backpressure", 0);

        final java.util.List<Map<String, Object>> bulletins = new java.util.ArrayList<>();
        final java.util.List<String> errors = new java.util.ArrayList<>();

        for (final JsonNode proc : listProcessors(pgId).path("processors")) {
            increment(processorsHealth, "total");
            final String runStatus = proc.path("status").path("runStatus").asText("STOPPED");
            switch (runStatus) {
                case "Running" -> increment(processorsHealth, "running");
                case "Stopped" -> increment(processorsHealth, "stopped");
                case "Invalid" -> {
                    increment(processorsHealth, "invalid");
                    errors.add("Processor '" + proc.path("component").path("name").asText() + "' is invalid");
                }
                case "Disabled" -> increment(processorsHealth, "disabled");
                default -> { /* no-op */ }
            }
        }

        try {
            for (final JsonNode svc : getControllerServices(pgId).path("controllerServices")) {
                increment(servicesHealth, "total");
                final String state = svc.path("component").path("state").asText("DISABLED");
                if ("ENABLED".equals(state)) {
                    increment(servicesHealth, "enabled");
                } else if ("DISABLED".equals(state)) {
                    increment(servicesHealth, "disabled");
                } else if (state.contains("INVALID") || state.contains("ERROR")) {
                    increment(servicesHealth, "invalid");
                    errors.add("Service '" + svc.path("component").path("name").asText() + "' is invalid");
                }
            }
        } catch (Exception ignored) {
            // Services might not be accessible at all levels, matching the Python implementation.
        }

        for (final JsonNode conn : listConnections(pgId).path("connections")) {
            increment(connectionsHealth, "total");
            final JsonNode snapshot = conn.path("status").path("aggregateSnapshot");
            if (snapshot.path("flowFilesQueued").asLong(0) > 0) {
                increment(connectionsHealth, "with_queued_data");
            }
            if (snapshot.path("percentUseCount").asInt(0) > 80) {
                increment(connectionsHealth, "backpressure");
                errors.add("Connection has backpressure (>80% full)");
            }
        }

        try {
            final JsonNode recent = getBulletins(null).path("bulletinBoard").path("bulletins");
            int count = 0;
            for (final JsonNode entry : recent) {
                if (count++ >= 10) {
                    break;
                }
                final JsonNode bulletin = entry.path("bulletin");
                final Map<String, Object> b = new LinkedHashMap<>();
                b.put("level", bulletin.path("level").asText(null));
                b.put("message", bulletin.path("message").asText(null));
                b.put("timestamp", bulletin.path("timestamp").asText(null));
                bulletins.add(b);
                final String level = bulletin.path("level").asText("");
                if ("ERROR".equals(level) || "WARN".equals(level)) {
                    errors.add(bulletin.path("message").asText(""));
                }
            }
        } catch (Exception ignored) {
            // Matches the Python implementation's best-effort bulletin fetch.
        }

        final String overallHealth;
        if ((int) processorsHealth.get("invalid") > 0 || (int) servicesHealth.get("invalid") > 0) {
            overallHealth = "UNHEALTHY";
        } else if ((int) connectionsHealth.get("backpressure") > 0 || !errors.isEmpty()) {
            overallHealth = "DEGRADED";
        } else {
            overallHealth = "HEALTHY";
        }

        final Map<String, Object> health = new LinkedHashMap<>();
        health.put("processGroupId", pgId);
        health.put("processors", processorsHealth);
        health.put("controllerServices", servicesHealth);
        health.put("connections", connectionsHealth);
        health.put("bulletins", bulletins);
        health.put("errors", errors);
        health.put("overallHealth", overallHealth);
        return health;
    }

    private static void increment(final Map<String, Object> map, final String key) {
        map.put(key, (int) map.get(key) + 1);
    }

    // ===== Write: processors =====

    public JsonNode startProcessor(final String processorId, final long version) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", version);
        body.put("state", "RUNNING");
        body.put("disconnectedNodeAcknowledged", false);
        return put("processors/" + processorId + "/run-status", body);
    }

    public JsonNode stopProcessor(final String processorId, final long version) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", version);
        body.put("state", "STOPPED");
        body.put("disconnectedNodeAcknowledged", false);
        return put("processors/" + processorId + "/run-status", body);
    }

    public JsonNode createProcessor(final String pgId, final String processorType, final String name,
                                     final double positionX, final double positionY) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", 0);
        final ObjectNode component = body.putObject("component");
        component.put("type", processorType);
        component.put("name", name);
        final ObjectNode position = component.putObject("position");
        position.put("x", positionX);
        position.put("y", positionY);
        return post("process-groups/" + pgId + "/processors", body);
    }

    public JsonNode updateProcessor(final String processorId, final long version, final Map<String, Object> config) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", version);
        body.set("component", mapper.valueToTree(config));
        return put("processors/" + processorId, body);
    }

    public JsonNode deleteProcessor(final String processorId, final long version) throws IOException, InterruptedException {
        return delete("processors/" + processorId, Map.of("version", String.valueOf(version), "disconnectedNodeAcknowledged", "false"));
    }

    /**
     * Deletes a processor, stopping it first if it is currently running. Best-effort: if the
     * processor does not reach STOPPED within the poll budget, the delete is still attempted and
     * fails with NiFi's own "processor is running" error, same as calling deleteProcessor directly.
     * Always re-fetches the current revision right before the delete call, so the caller-supplied
     * version only matters as a fallback (e.g. if the processor was already gone).
     */
    public JsonNode deleteProcessorSafely(final String processorId, final long version) throws IOException, InterruptedException {
        JsonNode processor = getProcessor(processorId);
        final String state = processor.path("component").path("state").asText(null);
        if ("RUNNING".equals(state)) {
            stopProcessor(processorId, processor.path("revision").path("version").asLong(version));
            processor = waitForProcessorState(processorId, "STOPPED", 10, 500L);
        }
        return deleteProcessor(processorId, processor.path("revision").path("version").asLong(version));
    }

    private JsonNode waitForProcessorState(final String processorId, final String targetState, final int maxPolls, final long pollIntervalMs)
            throws IOException, InterruptedException {
        JsonNode processor = getProcessor(processorId);
        for (int i = 0; i < maxPolls && !targetState.equals(processor.path("component").path("state").asText(null)); i++) {
            Thread.sleep(pollIntervalMs);
            processor = getProcessor(processorId);
        }
        return processor;
    }

    public JsonNode terminateProcessor(final String processorId, final long version) throws IOException, InterruptedException {
        try {
            stopProcessor(processorId, version);
            final Map<String, Object> result = new LinkedHashMap<>();
            result.put("status", "stopped_normally");
            result.put("message", "Processor stopped without needing termination");
            return mapper.valueToTree(result);
        } catch (Exception ignored) {
            // Fall through to a forced thread-termination, matching the Python implementation.
        }
        return delete("processors/" + processorId + "/threads", Map.of("version", String.valueOf(version)));
    }

    // ===== Write: connections =====

    public JsonNode createConnection(final String pgId, final String sourceId, final String sourceType,
                                      final String destinationId, final String destinationType,
                                      final List<String> relationships) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", 0);
        final ObjectNode component = body.putObject("component");
        final ObjectNode source = component.putObject("source");
        source.put("id", sourceId);
        source.put("groupId", pgId);
        source.put("type", sourceType);
        final ObjectNode destination = component.putObject("destination");
        destination.put("id", destinationId);
        destination.put("groupId", pgId);
        destination.put("type", destinationType);
        component.set("selectedRelationships", mapper.valueToTree(relationships));
        return post("process-groups/" + pgId + "/connections", body);
    }

    public JsonNode deleteConnection(final String connectionId, final long version) throws IOException, InterruptedException {
        return delete("connections/" + connectionId, Map.of("version", String.valueOf(version), "disconnectedNodeAcknowledged", "false"));
    }

    public JsonNode emptyConnectionQueue(final String connectionId) throws IOException, InterruptedException {
        return post("flowfile-queues/" + connectionId + "/drop-requests", mapper.createObjectNode());
    }

    /**
     * Deletes a connection, first dropping (and waiting for the drop of) any queued flowfiles -
     * NiFi refuses to delete a connection with a non-empty queue. Best-effort: if the drop request
     * does not finish within the poll budget, the delete is still attempted and fails with NiFi's
     * own "queue not empty" error, same as calling deleteConnection directly.
     */
    public JsonNode deleteConnectionSafely(final String connectionId, final long version) throws IOException, InterruptedException {
        final Map<String, Long> queueSize = getConnectionQueueSize(connectionId);
        if (queueSize.getOrDefault("flowFilesQueued", 0L) > 0) {
            emptyConnectionQueueAndWait(connectionId, 10, 500L);
        }
        final JsonNode connection = getConnection(connectionId);
        return deleteConnection(connectionId, connection.path("revision").path("version").asLong(version));
    }

    /** Like emptyConnectionQueue, but polls the drop request to completion (or the poll budget) before returning. */
    private JsonNode emptyConnectionQueueAndWait(final String connectionId, final int maxPolls, final long pollIntervalMs)
            throws IOException, InterruptedException {
        JsonNode dropRequest = post("flowfile-queues/" + connectionId + "/drop-requests", mapper.createObjectNode())
                .path("dropRequest");
        final String requestId = dropRequest.path("id").asText(null);
        try {
            for (int i = 0; i < maxPolls && !dropRequest.path("finished").asBoolean(false); i++) {
                Thread.sleep(pollIntervalMs);
                dropRequest = get("flowfile-queues/" + connectionId + "/drop-requests/" + requestId, null).path("dropRequest");
            }
        } finally {
            if (requestId != null) {
                try {
                    delete("flowfile-queues/" + connectionId + "/drop-requests/" + requestId, null);
                } catch (Exception ignored) {
                    // Best-effort cleanup; the request also expires on its own, matching listQueueFlowfiles' pattern.
                }
            }
        }
        return dropRequest;
    }

    // ===== Write: controller services =====

    public JsonNode enableControllerService(final String serviceId, final long version) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", version);
        body.put("state", "ENABLED");
        return put("controller-services/" + serviceId + "/run-status", body);
    }

    public JsonNode disableControllerService(final String serviceId, final long version) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", version);
        body.put("state", "DISABLED");
        return put("controller-services/" + serviceId + "/run-status", body);
    }

    public JsonNode createControllerService(final String pgId, final String serviceType, final String name) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", 0);
        final ObjectNode component = body.putObject("component");
        component.put("type", serviceType);
        component.put("name", name);
        return post("process-groups/" + pgId + "/controller-services", body);
    }

    public JsonNode updateControllerServiceProperties(final String serviceId, final long version, final Map<String, Object> properties) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", version);
        final ObjectNode component = body.putObject("component");
        component.put("id", serviceId);
        component.set("properties", mapper.valueToTree(properties));
        return put("controller-services/" + serviceId, body);
    }

    public JsonNode deleteControllerService(final String serviceId, final long version) throws IOException, InterruptedException {
        return delete("controller-services/" + serviceId, Map.of("version", String.valueOf(version), "disconnectedNodeAcknowledged", "false"));
    }

    /**
     * Deletes a controller service, disabling it first if it is currently enabled. Best-effort: if
     * the service does not reach DISABLED within the poll budget, the delete is still attempted and
     * fails with NiFi's own "service is enabled" error, same as calling deleteControllerService directly.
     */
    public JsonNode deleteControllerServiceSafely(final String serviceId, final long version) throws IOException, InterruptedException {
        JsonNode service = getControllerService(serviceId);
        final String state = service.path("component").path("state").asText(null);
        if ("ENABLED".equals(state)) {
            disableControllerService(serviceId, service.path("revision").path("version").asLong(version));
            service = waitForControllerServiceState(serviceId, "DISABLED", 10, 500L);
        }
        return deleteControllerService(serviceId, service.path("revision").path("version").asLong(version));
    }

    private JsonNode waitForControllerServiceState(final String serviceId, final String targetState, final int maxPolls, final long pollIntervalMs)
            throws IOException, InterruptedException {
        JsonNode service = getControllerService(serviceId);
        for (int i = 0; i < maxPolls && !targetState.equals(service.path("component").path("state").asText(null)); i++) {
            Thread.sleep(pollIntervalMs);
            service = getControllerService(serviceId);
        }
        return service;
    }

    // ===== Write: process groups =====

    public JsonNode createProcessGroup(final String parentId, final String name, final double positionX, final double positionY) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", 0);
        final ObjectNode component = body.putObject("component");
        component.put("name", name);
        final ObjectNode position = component.putObject("position");
        position.put("x", positionX);
        position.put("y", positionY);
        return post("process-groups/" + parentId + "/process-groups", body);
    }

    public JsonNode updateProcessGroup(final String pgId, final long version, final String name) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", version);
        final ObjectNode component = body.putObject("component");
        component.put("id", pgId);
        component.put("name", name);
        return put("process-groups/" + pgId, body);
    }

    public JsonNode deleteProcessGroup(final String pgId, final long version) throws IOException, InterruptedException {
        return delete("process-groups/" + pgId, Map.of("version", String.valueOf(version), "disconnectedNodeAcknowledged", "false"));
    }

    public JsonNode applyParameterContextToProcessGroup(final String pgId, final long pgVersion, final String contextId) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", pgVersion);
        final ObjectNode component = body.putObject("component");
        component.put("id", pgId);
        component.putObject("parameterContext").put("id", contextId);
        return put("process-groups/" + pgId, body);
    }

    // ===== Flow-as-code: export / import / replace =====
    //
    // Not present in the sibling Python project - these three endpoints are new to this codebase,
    // sourced directly from NiFi's own REST API (org.apache.nifi.web.api.ProcessGroupResource in
    // apache/nifi), not ported from the Python client. Concept (git-friendly export/diff/import
    // for NiFi flows) follows ms82119/NiFiMCP's flow-as-code tools, reimplemented against the raw
    // NiFi endpoints rather than its Python client.

    /** GET {id}/download: the process group's flow definition as a RegisteredFlowSnapshot JSON, suitable for
     * returning to the caller to save wherever they like (this gateway has no meaningful "local disk" of its
     * own - it runs inside the NiFi JVM, not on the MCP client's machine). */
    public JsonNode downloadFlowDefinition(final String pgId, final boolean includeReferencedServices) throws IOException, InterruptedException {
        return get("process-groups/" + pgId + "/download", Map.of("includeReferencedServices", String.valueOf(includeReferencedServices)));
    }

    /** POST {parentId}/process-groups/upload (multipart): creates a NEW child process group from a flow
     * definition JSON (as returned by downloadFlowDefinition, or hand-built). Non-destructive - safe default
     * for bringing a flow-as-code file into a sandbox to inspect or diff against the live flow. */
    public JsonNode uploadFlowDefinition(final String parentId, final JsonNode flowDefinition, final String groupName,
                                          final double positionX, final double positionY) throws IOException, InterruptedException {
        final Map<String, String> fields = new LinkedHashMap<>();
        fields.put("groupName", groupName);
        fields.put("positionX", String.valueOf(positionX));
        fields.put("positionY", String.valueOf(positionY));
        fields.put("clientId", java.util.UUID.randomUUID().toString());
        fields.put("disconnectedNodeAcknowledged", "false");
        final byte[] fileBytes = mapper.writeValueAsBytes(flowDefinition);
        return sendMultipart("process-groups/" + parentId + "/process-groups/upload", fields, "file", "flow.json", fileBytes);
    }

    /** PUT {id}/flow-contents: replaces an EXISTING process group's contents with a flow definition JSON.
     * Destructive - NiFi itself enforces that the target group is not under version control and that the
     * snapshot does not touch any currently-running processor or enabled controller service (fails with a
     * clear NiFi error otherwise; this method does no client-side stop/disable, unlike the delete*Safely
     * methods above - this one is deliberately not "safe", the caller must stop things first on purpose). */
    public JsonNode replaceProcessGroupContents(final String pgId, final long version, final JsonNode flowDefinition) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("processGroupRevision").put("version", version);
        body.set("versionedFlowSnapshot", flowDefinition);
        body.put("disconnectedNodeAcknowledged", false);
        return put("process-groups/" + pgId + "/flow-contents", body);
    }

    // ===== Write: ports =====

    public JsonNode createInputPort(final String pgId, final String name, final double positionX, final double positionY) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", 0);
        final ObjectNode component = body.putObject("component");
        component.put("name", name);
        final ObjectNode position = component.putObject("position");
        position.put("x", positionX);
        position.put("y", positionY);
        return post("process-groups/" + pgId + "/input-ports", body);
    }

    public JsonNode createOutputPort(final String pgId, final String name, final double positionX, final double positionY) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", 0);
        final ObjectNode component = body.putObject("component");
        component.put("name", name);
        final ObjectNode position = component.putObject("position");
        position.put("x", positionX);
        position.put("y", positionY);
        return post("process-groups/" + pgId + "/output-ports", body);
    }

    public JsonNode updateInputPort(final String portId, final long version, final String name) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", version);
        final ObjectNode component = body.putObject("component");
        component.put("id", portId);
        component.put("name", name);
        return put("input-ports/" + portId, body);
    }

    public JsonNode updateOutputPort(final String portId, final long version, final String name) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", version);
        final ObjectNode component = body.putObject("component");
        component.put("id", portId);
        component.put("name", name);
        return put("output-ports/" + portId, body);
    }

    public JsonNode deleteInputPort(final String portId, final long version) throws IOException, InterruptedException {
        return delete("input-ports/" + portId, Map.of("version", String.valueOf(version), "disconnectedNodeAcknowledged", "false"));
    }

    public JsonNode deleteOutputPort(final String portId, final long version) throws IOException, InterruptedException {
        return delete("output-ports/" + portId, Map.of("version", String.valueOf(version), "disconnectedNodeAcknowledged", "false"));
    }

    public JsonNode startInputPort(final String portId, final long version) throws IOException, InterruptedException {
        return setPortState("input-ports", portId, version, "RUNNING");
    }

    public JsonNode stopInputPort(final String portId, final long version) throws IOException, InterruptedException {
        return setPortState("input-ports", portId, version, "STOPPED");
    }

    public JsonNode startOutputPort(final String portId, final long version) throws IOException, InterruptedException {
        return setPortState("output-ports", portId, version, "RUNNING");
    }

    public JsonNode stopOutputPort(final String portId, final long version) throws IOException, InterruptedException {
        return setPortState("output-ports", portId, version, "STOPPED");
    }

    private JsonNode setPortState(final String portKind, final String portId, final long version, final String state) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", version);
        body.put("state", state);
        return put(portKind + "/" + portId + "/run-status", body);
    }

    // ===== Write: parameter contexts =====

    public JsonNode createParameterContext(final String name, final String description, final List<Map<String, Object>> parameters) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", 0);
        final ObjectNode component = body.putObject("component");
        component.put("name", name);
        component.put("description", description == null ? "" : description);
        component.set("parameters", buildParameterEntries(parameters));
        return post("parameter-contexts", body);
    }

    public JsonNode updateParameterContext(final String contextId, final long version, final String name, final List<Map<String, Object>> parameters) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("revision").put("version", version);
        final ObjectNode component = body.putObject("component");
        component.put("id", contextId);
        if (name != null) {
            component.put("name", name);
        }
        if (parameters != null) {
            component.set("parameters", buildParameterEntries(parameters));
        }
        return put("parameter-contexts/" + contextId, body);
    }

    private com.fasterxml.jackson.databind.node.ArrayNode buildParameterEntries(final List<Map<String, Object>> parameters) {
        final com.fasterxml.jackson.databind.node.ArrayNode array = mapper.createArrayNode();
        if (parameters == null) {
            return array;
        }
        for (final Map<String, Object> param : parameters) {
            final ObjectNode entry = array.addObject();
            final ObjectNode p = entry.putObject("parameter");
            p.put("name", String.valueOf(param.get("name")));
            p.put("value", param.get("value") == null ? null : String.valueOf(param.get("value")));
            p.put("sensitive", Boolean.TRUE.equals(param.get("sensitive")));
            if (param.get("description") != null) {
                p.put("description", String.valueOf(param.get("description")));
            }
        }
        return array;
    }

    public JsonNode deleteParameterContext(final String contextId, final long version) throws IOException, InterruptedException {
        return delete("parameter-contexts/" + contextId, Map.of("version", String.valueOf(version)));
    }

    // ===== Write: bulk operations =====

    /** Mirrors NiFiClient.start_all_processors_in_group(). */
    public Map<String, Object> startAllProcessorsInGroup(final String pgId) throws IOException, InterruptedException {
        return bulkProcessorRunStatus(pgId, "Running", true);
    }

    /** Mirrors NiFiClient.stop_all_processors_in_group(). */
    public Map<String, Object> stopAllProcessorsInGroup(final String pgId) throws IOException, InterruptedException {
        return bulkProcessorRunStatus(pgId, "Stopped", false);
    }

    private Map<String, Object> bulkProcessorRunStatus(final String pgId, final String alreadyState, final boolean start) throws IOException, InterruptedException {
        final String doneKey = start ? "started" : "stopped";
        final String alreadyKey = start ? "already_running" : "already_stopped";
        final List<Map<String, Object>> done = new java.util.ArrayList<>();
        final List<Map<String, Object>> already = new java.util.ArrayList<>();
        final List<Map<String, Object>> failed = new java.util.ArrayList<>();

        for (final JsonNode proc : listProcessors(pgId).path("processors")) {
            final String id = proc.path("id").asText();
            final String name = proc.path("component").path("name").asText(null);
            final String state = proc.path("status").path("runStatus").asText("Stopped");
            final long version = proc.path("revision").path("version").asLong(0);

            if (alreadyState.equals(state)) {
                already.add(nameEntry(id, name));
            } else {
                try {
                    if (start) {
                        startProcessor(id, version);
                    } else {
                        stopProcessor(id, version);
                    }
                    done.add(nameEntry(id, name));
                } catch (Exception e) {
                    failed.add(nameEntryWithError(id, name, e));
                }
            }
        }

        final Map<String, Object> result = new LinkedHashMap<>();
        result.put(doneKey, done);
        result.put(alreadyKey, already);
        result.put("failed", failed);
        return result;
    }

    /** Mirrors NiFiClient.enable_all_controller_services_in_group(). */
    public Map<String, Object> enableAllControllerServicesInGroup(final String pgId) throws IOException, InterruptedException {
        final List<Map<String, Object>> enabled = new java.util.ArrayList<>();
        final List<Map<String, Object>> already = new java.util.ArrayList<>();
        final List<Map<String, Object>> failed = new java.util.ArrayList<>();

        for (final JsonNode svc : getControllerServices(pgId).path("controllerServices")) {
            final String id = svc.path("id").asText();
            final String name = svc.path("component").path("name").asText(null);
            final String state = svc.path("component").path("state").asText("DISABLED");
            final long version = svc.path("revision").path("version").asLong(0);

            if ("ENABLED".equals(state)) {
                already.add(nameEntry(id, name));
            } else {
                try {
                    enableControllerService(id, version);
                    enabled.add(nameEntry(id, name));
                } catch (Exception e) {
                    failed.add(nameEntryWithError(id, name, e));
                }
            }
        }

        final Map<String, Object> result = new LinkedHashMap<>();
        result.put("enabled", enabled);
        result.put("already_enabled", already);
        result.put("failed", failed);
        return result;
    }

    private static Map<String, Object> nameEntry(final String id, final String name) {
        final Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("id", id);
        entry.put("name", name);
        return entry;
    }

    private static Map<String, Object> nameEntryWithError(final String id, final String name, final Exception e) {
        final Map<String, Object> entry = nameEntry(id, name);
        entry.put("error", e.getMessage());
        return entry;
    }

    // ===== HTTP plumbing =====

    private JsonNode get(final String path, final Map<String, String> queryParams) throws IOException, InterruptedException {
        return send("GET", path, queryParams, null);
    }

    private JsonNode post(final String path, final Object body) throws IOException, InterruptedException {
        return send("POST", path, null, body);
    }

    private JsonNode put(final String path, final Object body) throws IOException, InterruptedException {
        return send("PUT", path, null, body);
    }

    private JsonNode delete(final String path, final Map<String, String> queryParams) throws IOException, InterruptedException {
        return send("DELETE", path, queryParams, null);
    }

    private JsonNode send(final String method, final String path, final Map<String, String> queryParams, final Object body)
            throws IOException, InterruptedException {
        final StringBuilder url = new StringBuilder(baseUrl).append('/').append(path);
        if (queryParams != null && !queryParams.isEmpty()) {
            url.append('?');
            boolean first = true;
            for (final Map.Entry<String, String> e : queryParams.entrySet()) {
                if (e.getValue() == null) {
                    continue;
                }
                if (!first) {
                    url.append('&');
                }
                url.append(URLEncoder.encode(e.getKey(), StandardCharsets.UTF_8))
                        .append('=')
                        .append(URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8));
                first = false;
            }
        }

        final HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url.toString()))
                .timeout(Duration.ofSeconds(30))
                .header("Accept", "application/json");

        final HttpRequest.BodyPublisher publisher;
        if (body != null) {
            builder.header("Content-Type", "application/json");
            publisher = HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body));
        } else {
            publisher = HttpRequest.BodyPublishers.noBody();
        }
        builder.method(method, publisher);

        final HttpResponse<String> response = httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) {
            throw new NiFiApiException(method + " " + path + " failed: HTTP " + response.statusCode() + " - " + response.body(), response.statusCode());
        }
        final String responseBody = response.body();
        return (responseBody == null || responseBody.isBlank()) ? mapper.createObjectNode() : mapper.readTree(responseBody);
    }

    /**
     * POSTs a {@code multipart/form-data} body: plain string fields plus one file part. Only
     * {@link #uploadFlowDefinition} needs this - every other write in this class is a plain JSON
     * body, which {@link #send} already handles; {@code java.net.http.HttpClient} has no built-in
     * multipart support, so this builds the body by hand.
     */
    private JsonNode sendMultipart(final String path, final Map<String, String> fields, final String fileFieldName,
                                    final String fileName, final byte[] fileBytes) throws IOException, InterruptedException {
        final String boundary = "NiFiMcpGatewayBoundary" + java.util.UUID.randomUUID();
        final String crlf = "\r\n";
        final java.io.ByteArrayOutputStream body = new java.io.ByteArrayOutputStream();
        for (final Map.Entry<String, String> e : fields.entrySet()) {
            body.write(("--" + boundary + crlf).getBytes(StandardCharsets.UTF_8));
            body.write(("Content-Disposition: form-data; name=\"" + e.getKey() + "\"" + crlf + crlf).getBytes(StandardCharsets.UTF_8));
            body.write((e.getValue() == null ? "" : e.getValue()).getBytes(StandardCharsets.UTF_8));
            body.write(crlf.getBytes(StandardCharsets.UTF_8));
        }
        body.write(("--" + boundary + crlf).getBytes(StandardCharsets.UTF_8));
        body.write(("Content-Disposition: form-data; name=\"" + fileFieldName + "\"; filename=\"" + fileName + "\"" + crlf)
                .getBytes(StandardCharsets.UTF_8));
        body.write(("Content-Type: application/json" + crlf + crlf).getBytes(StandardCharsets.UTF_8));
        body.write(fileBytes);
        body.write(crlf.getBytes(StandardCharsets.UTF_8));
        body.write(("--" + boundary + "--" + crlf).getBytes(StandardCharsets.UTF_8));

        final HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + "/" + path))
                .timeout(Duration.ofSeconds(30))
                .header("Accept", "application/json")
                .header("Content-Type", "multipart/form-data; boundary=" + boundary)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body.toByteArray()))
                .build();
        final HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) {
            throw new NiFiApiException("POST " + path + " failed: HTTP " + response.statusCode() + " - " + response.body(), response.statusCode());
        }
        final String responseBody = response.body();
        return (responseBody == null || responseBody.isBlank()) ? mapper.createObjectNode() : mapper.readTree(responseBody);
    }

    /** A raw (non-JSON) HTTP response: flowfile/provenance-event content endpoints return arbitrary bytes. */
    private record RawResponse(String contentType, byte[] body) {
    }

    private RawResponse getRaw(final String path) throws IOException, InterruptedException {
        final HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + "/" + path))
                .timeout(Duration.ofSeconds(30))
                .GET()
                .build();
        final HttpResponse<byte[]> response = httpClient.send(request, HttpResponse.BodyHandlers.ofByteArray());
        if (response.statusCode() / 100 != 2) {
            throw new NiFiApiException("GET " + path + " failed: HTTP " + response.statusCode(), response.statusCode());
        }
        final String contentType = response.headers().firstValue("Content-Type").orElse("application/octet-stream");
        return new RawResponse(contentType, response.body());
    }

    /** Mirrors NiFiClient._content_response(): shape a raw content response for LLM consumption. */
    private static Map<String, Object> contentResponse(final RawResponse resp, final int maxBytes) {
        final byte[] raw = resp.body();
        final int totalBytes = raw.length;
        final int previewLength = Math.min(maxBytes, totalBytes);
        final byte[] preview = java.util.Arrays.copyOf(raw, previewLength);

        String text;
        String encoding;
        final java.nio.charset.CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
                .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT);
        try {
            text = decoder.decode(java.nio.ByteBuffer.wrap(preview)).toString();
            encoding = "utf-8";
        } catch (java.nio.charset.CharacterCodingException e) {
            text = java.util.Base64.getEncoder().encodeToString(preview);
            encoding = "base64";
        }

        final Map<String, Object> result = new LinkedHashMap<>();
        result.put("contentType", resp.contentType());
        result.put("totalBytes", totalBytes);
        result.put("returnedBytes", preview.length);
        result.put("truncated", totalBytes > maxBytes);
        result.put("encoding", encoding);
        result.put("content", text);
        return result;
    }

    // ===== FlowFile queue & provenance (debug tools) - ported from the flowfile-provenance-diagnostics-tools branch =====

    /** Mirrors NiFiClient.list_queue_flowfiles(): submit a listing request, poll until finished, clean up. */
    public Map<String, Object> listQueueFlowfiles(final String connectionId, final int maxResults) throws IOException, InterruptedException {
        return listQueueFlowfiles(connectionId, maxResults, 20, 500L);
    }

    public Map<String, Object> listQueueFlowfiles(final String connectionId, final int maxResults, final int maxPolls, final long pollIntervalMs)
            throws IOException, InterruptedException {
        JsonNode listingRequest = post("flowfile-queues/" + connectionId + "/listing-requests", mapper.createObjectNode())
                .path("listingRequest");
        final String requestId = listingRequest.path("id").asText(null);
        try {
            for (int i = 0; i < maxPolls && !listingRequest.path("finished").asBoolean(false); i++) {
                Thread.sleep(pollIntervalMs);
                listingRequest = get("flowfile-queues/" + connectionId + "/listing-requests/" + requestId, null).path("listingRequest");
            }
        } finally {
            if (requestId != null) {
                try {
                    delete("flowfile-queues/" + connectionId + "/listing-requests/" + requestId, null);
                } catch (Exception ignored) {
                    // Best-effort cleanup; the request also expires on its own, matching the Python implementation.
                }
            }
        }

        final JsonNode summaries = listingRequest.path("flowFileSummaries");
        final List<JsonNode> truncated = new java.util.ArrayList<>();
        int count = 0;
        for (final JsonNode s : summaries) {
            if (count++ >= maxResults) {
                break;
            }
            truncated.add(s);
        }

        final Map<String, Object> result = new LinkedHashMap<>();
        result.put("finished", listingRequest.path("finished").asBoolean(false));
        result.put("queueSize", listingRequest.path("queueSize"));
        result.put("flowfiles", truncated);
        return result;
    }

    public JsonNode getFlowfileDetails(final String connectionId, final String flowfileUuid) throws IOException, InterruptedException {
        return get("flowfile-queues/" + connectionId + "/flowfiles/" + flowfileUuid, null);
    }

    public Map<String, Object> getFlowfileContent(final String connectionId, final String flowfileUuid, final int maxBytes) throws IOException, InterruptedException {
        return contentResponse(getRaw("flowfile-queues/" + connectionId + "/flowfiles/" + flowfileUuid + "/content"), maxBytes);
    }

    /** Mirrors NiFiClient.search_provenance(): submit a query, poll until finished, clean up. */
    public Map<String, Object> searchProvenance(final Map<String, String> searchTerms, final String componentId, final String flowfileUuid,
                                                 final String startDate, final String endDate, final int maxResults) throws IOException, InterruptedException {
        final ObjectNode terms = mapper.createObjectNode();
        if (searchTerms != null) {
            searchTerms.forEach((k, v) -> terms.putObject(k).put("value", v));
        }
        if (componentId != null) {
            terms.putObject("ProcessorID").put("value", componentId);
        }
        if (flowfileUuid != null) {
            terms.putObject("FlowFileUUID").put("value", flowfileUuid);
        }

        final ObjectNode requestNode = mapper.createObjectNode();
        requestNode.put("maxResults", maxResults);
        if (!terms.isEmpty()) {
            requestNode.set("searchTerms", terms);
        }
        if (startDate != null) {
            requestNode.put("startDate", startDate);
        }
        if (endDate != null) {
            requestNode.put("endDate", endDate);
        }
        final ObjectNode body = mapper.createObjectNode();
        body.putObject("provenance").set("request", requestNode);

        JsonNode provenance = post("provenance", body).path("provenance");
        final String queryId = provenance.path("id").asText(null);
        try {
            for (int i = 0; i < 20 && !provenance.path("finished").asBoolean(false); i++) {
                Thread.sleep(500L);
                provenance = get("provenance/" + queryId, null).path("provenance");
            }
        } finally {
            if (queryId != null) {
                try {
                    delete("provenance/" + queryId, null);
                } catch (Exception ignored) {
                    // Best-effort cleanup; the query also expires on its own, matching the Python implementation.
                }
            }
        }

        final JsonNode results = provenance.path("results");
        final Map<String, Object> result = new LinkedHashMap<>();
        result.put("finished", provenance.path("finished").asBoolean(false));
        result.put("total", results.path("total").isMissingNode() ? null : results.path("total").asText());
        result.put("events", results.path("provenanceEvents"));
        return result;
    }

    public JsonNode getProvenanceEvent(final String eventId) throws IOException, InterruptedException {
        return get("provenance-events/" + eventId, null);
    }

    public Map<String, Object> getProvenanceEventContent(final String eventId, final String direction, final int maxBytes) throws IOException, InterruptedException {
        final String d = direction.toLowerCase();
        if (!d.equals("input") && !d.equals("output")) {
            throw new IllegalArgumentException("direction must be 'input' or 'output'");
        }
        return contentResponse(getRaw("provenance-events/" + eventId + "/content/" + d), maxBytes);
    }

    /**
     * Mirrors NiFiClient.replay_flowfile_from_provenance() - except that Python implementation's
     * endpoint, {@code POST provenance-events/{id}/replays}, does not actually exist on NiFi's
     * REST API (confirmed 404 against a real NiFi 2.9.0). The real endpoint is the collection
     * resource {@code POST provenance-events/replays} with the event id in the JSON body, not
     * the URL path - confirmed 201 with a real replay against a real NiFi instance.
     */
    public JsonNode replayFlowfileFromProvenance(final String eventId) throws IOException, InterruptedException {
        final ObjectNode body = mapper.createObjectNode();
        body.put("eventId", Long.parseLong(eventId));
        return post("provenance-events/replays", body);
    }

    // ===== Operational diagnostics - ported from the flowfile-provenance-diagnostics-tools branch =====

    public JsonNode getSystemDiagnostics() throws IOException, InterruptedException {
        return get("system-diagnostics", null);
    }

    public JsonNode getProcessorDiagnostics(final String processorId) throws IOException, InterruptedException {
        return get("processors/" + processorId + "/diagnostics", null);
    }

    public JsonNode getClusterSummary() throws IOException, InterruptedException {
        return get("flow/cluster/summary", null);
    }

    /** Mirrors NiFiClient.list_cluster_nodes(): {"clustered": false} for a standalone instance instead of an error. */
    public Map<String, Object> listClusterNodes() throws IOException, InterruptedException {
        try {
            final JsonNode nodes = get("controller/cluster", null);
            final Map<String, Object> result = new LinkedHashMap<>();
            result.put("clustered", true);
            nodes.fields().forEachRemaining(e -> result.put(e.getKey(), e.getValue()));
            return result;
        } catch (NiFiApiException e) {
            if (e.getStatusCode() == 404 || e.getStatusCode() == 409) {
                final Map<String, Object> result = new LinkedHashMap<>();
                result.put("clustered", false);
                result.put("nodes", List.of());
                return result;
            }
            throw e;
        }
    }

    public JsonNode listCounters() throws IOException, InterruptedException {
        return get("counters", null);
    }

    public JsonNode resetCounter(final String counterId) throws IOException, InterruptedException {
        return put("counters/" + counterId, mapper.createObjectNode());
    }
}
