package io.vlombardo.nifi.mcp.gateway;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.Content;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.modelcontextprotocol.spec.McpSchema.Tool;
import io.vlombardo.nifi.mcp.gateway.flowguide.FlowBuilderGuide;
import io.vlombardo.nifi.mcp.gateway.flowguide.NiFiBestPractices;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Registers NiFi inspection and management tools on an already-built {@link McpSyncServer}.
 *
 * <p>Full parity with the tool set exposed by the standalone Python server in
 * {@code ../NiFi-MCP-Server-cloudera/src/nifi_mcp_server/server.py}, minus the two Knox/env-var
 * specific tools ({@code check_configuration}, {@code get_setup_instructions}) which have no
 * equivalent in this mTLS/PropertyDescriptor-based design.
 *
 * <p>Two JSON mappers are in play, deliberately kept separate:
 * <ul>
 *   <li>{@code jacksonMapper} (Jackson 2, {@code com.fasterxml.jackson.databind}) - used to
 *       serialize/parse everything that flows through {@link NiFiApiClient}, which has nothing
 *       to do with the MCP SDK.</li>
 *   <li>{@code mcpJsonMapper} (Jackson 3, {@code io.modelcontextprotocol.json.McpJsonMapper}) -
 *       required by the MCP SDK itself to parse the raw JSON Schema strings below into
 *       {@code Tool.inputSchema()}.
 * </ul>
 */
public final class McpToolRegistrar {

    private McpToolRegistrar() {
    }

    /**
     * Registers every tool. Read-only tools (including a handful the original Python server
     * happens to register unconditionally even though they're read-only, like
     * {@code get_controller_service_details}) are always available; the rest are gated behind
     * {@code enableWriteOperations}, mirroring the Python server's {@code NIFI_READONLY} switch.
     */
    public static void registerTools(final McpSyncServer server, final NiFiApiClient client,
                                      final McpJsonMapper mcpJsonMapper, final ObjectMapper jacksonMapper,
                                      final boolean enableWriteOperations, final PhaseGate phaseGate,
                                      final DryRunGate dryRunGate, final AuditLog auditLog) {
        registerAlwaysAvailableTools(server, client, mcpJsonMapper, jacksonMapper, phaseGate, dryRunGate, auditLog);
        if (enableWriteOperations) {
            registerWriteTools(server, client, mcpJsonMapper, jacksonMapper, phaseGate, dryRunGate, auditLog);
        }
    }

    // Single-phase allow-sets, reused across the write tool registrations below.
    private static final Set<NiFiPhase> PHASE_BUILD = EnumSet.of(NiFiPhase.BUILD);
    private static final Set<NiFiPhase> PHASE_MODIFY = EnumSet.of(NiFiPhase.MODIFY);
    private static final Set<NiFiPhase> PHASE_OPERATE = EnumSet.of(NiFiPhase.OPERATE);

    // =========================================================================================
    // Always-available tools (read-only, plus guidance tools that never touch the flow)
    // =========================================================================================

    private static void registerAlwaysAvailableTools(final McpSyncServer server, final NiFiApiClient client,
                                                       final McpJsonMapper mcpJsonMapper, final ObjectMapper jacksonMapper,
                                                       final PhaseGate phaseGate, final DryRunGate dryRunGate,
                                                       final AuditLog auditLog) {
        server.addTool(tool(mcpJsonMapper, auditLog,
                "set_dry_run",
                "Get or set this gateway's dry-run mode. While on, every WRITE/CONTROL tool describes what it "
                        + "would do instead of calling the NiFi REST API - no changes are made. Read-only tools "
                        + "are never affected and always execute for real. Call with no 'dry_run' argument to "
                        + "read the current value without changing it. Shared by every client connected to this "
                        + "gateway and persists until changed again or the reporting task restarts.",
                schema(opt("dry_run", "boolean")),
                (exchange, request) -> {
                    final boolean previous = dryRunGate.get();
                    boolean current = previous;
                    if (request.arguments().containsKey("dry_run")) {
                        current = boolArg(request, "dry_run", previous);
                        dryRunGate.set(current);
                    }
                    final Map<String, Object> result = new LinkedHashMap<>();
                    result.put("previous_dry_run", previous);
                    result.put("current_dry_run", current);
                    return jsonResult(jacksonMapper, result);
                }
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "set_nifi_phase",
                "Get or set this gateway's current operational phase, which restricts which WRITE tools are "
                        + "callable right now (read-only tools are always available regardless of phase). REVIEW "
                        + "allows none of the write tools; BUILD allows create_* tools; MODIFY allows "
                        + "update_*/delete_* tools; OPERATE allows start_*/stop_*/enable_*/disable_* and other "
                        + "runtime-action tools; ALL (default) allows every write tool. Call with no 'phase' "
                        + "argument to read the current phase without changing it. The phase is shared by every "
                        + "client connected to this gateway and persists until changed again or the reporting "
                        + "task restarts.",
                schema(opt("phase", "string")),
                (exchange, request) -> {
                    final String requested = stringArg(request, "phase");
                    final NiFiPhase previous = phaseGate.get();
                    NiFiPhase current = previous;
                    if (requested != null && !requested.isBlank()) {
                        current = NiFiPhase.parse(requested);
                        phaseGate.set(current);
                    }
                    final Map<String, Object> result = new LinkedHashMap<>();
                    result.put("previous_phase", previous.name());
                    result.put("current_phase", current.name());
                    result.put("allowed_values", List.of("REVIEW", "BUILD", "MODIFY", "OPERATE", "ALL"));
                    return jsonResult(jacksonMapper, result);
                }
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_nifi_version",
                "Get NiFi version and build information. Works with both NiFi 1.x and 2.x.",
                schema(),
                (exchange, request) -> {
                    final JsonNode data = client.getVersionInfo();
                    final int[] v = client.getVersionTuple();
                    final Map<String, Object> result = new LinkedHashMap<>();
                    result.put("version_info", data);
                    result.put("parsed_version", v[0] + "." + v[1] + "." + v[2]);
                    result.put("is_nifi_2x", v[0] >= 2);
                    result.put("major_version", v[0]);
                    return jsonResult(jacksonMapper, result);
                }
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_root_process_group",
                "Return the root process group (read-only).",
                schema(),
                (exchange, request) -> jsonResult(jacksonMapper, client.getRootProcessGroup())
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "list_processors",
                "List processors in a process group (read-only).",
                schema(req("process_group_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.listProcessors(stringArg(request, "process_group_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "list_connections",
                "List connections in a process group (read-only).",
                schema(req("process_group_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.listConnections(stringArg(request, "process_group_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_bulletins",
                "Get recent bulletins since a timestamp in ms (read-only).",
                schema(opt("after_ms", "integer")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getBulletins(longArg(request, "after_ms")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "list_parameter_contexts",
                "List parameter contexts (read-only). Schema may differ slightly between NiFi 1.x and 2.x.",
                schema(),
                (exchange, request) -> jsonResult(jacksonMapper, client.listParameterContexts())
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_controller_services",
                "Get controller services (read-only). If process_group_id is omitted, returns controller-level services.",
                schema(opt("process_group_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getControllerServices(stringArg(request, "process_group_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_processor_types",
                "Get all available processor types (read-only). Useful for discovering what processors can be created.",
                schema(),
                (exchange, request) -> jsonResult(jacksonMapper, client.getProcessorTypes())
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "search_flow",
                "Search the NiFi flow for components (read-only): processors, connections, and other components matching the query.",
                schema(req("query", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.searchFlow(stringArg(request, "query")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_connection_details",
                "Get details about a specific connection including queue size and relationships (read-only).",
                schema(req("connection_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getConnection(stringArg(request, "connection_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_processor_details",
                "Get detailed information about a specific processor including configuration (read-only).",
                schema(req("processor_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getProcessor(stringArg(request, "processor_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "list_input_ports",
                "List input ports for a process group (read-only).",
                schema(req("process_group_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getInputPorts(stringArg(request, "process_group_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "list_output_ports",
                "List output ports for a process group (read-only).",
                schema(req("process_group_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getOutputPorts(stringArg(request, "process_group_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_processor_state",
                "Get just the state of a processor (RUNNING, STOPPED, DISABLED, etc.) - a quick status check without fetching full details.",
                schema(req("processor_id", "string")),
                (exchange, request) -> {
                    final String state = client.getProcessorState(stringArg(request, "processor_id"));
                    return textResult(state == null ? "UNKNOWN" : state);
                }
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "check_connection_queue",
                "Check queue size for a connection (flowfile count and bytes). Useful before deleting connections - they must be empty.",
                schema(req("connection_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getConnectionQueueSize(stringArg(request, "connection_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_flow_summary",
                "Get summary statistics for a process group: processor counts by state, connection count, and total queued data.",
                schema(req("process_group_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getFlowSummary(stringArg(request, "process_group_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "analyze_flow_build_request",
                "Analyze a user's request to build a NiFi flow and identify a matching pattern (SQL to Iceberg, Kafka to S3, etc.), "
                        + "returning the requirements to gather before building. Use this BEFORE creating processors for complex flows.",
                schema(req("user_request", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, FlowBuilderGuide.analyzeFlowRequest(stringArg(request, "user_request")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_best_practices_guide",
                "Get the NiFi flow building best practices guide (process group organization, naming, lifecycle, safety, etc.).",
                schema(),
                (exchange, request) -> textResult(NiFiBestPractices.getBestPracticesGuide())
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_recommended_workflow",
                "Get a recommended step-by-step workflow for building a specific flow described by the user.",
                schema(req("user_request", "string")),
                (exchange, request) -> textResult(NiFiBestPractices.getRecommendedWorkflowForRequest(stringArg(request, "user_request")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_controller_service_details",
                "Get detailed controller service information including properties and state. Use before updating a service.",
                schema(req("service_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getControllerService(stringArg(request, "service_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "find_controller_services_by_type",
                "Find controller services by type to check if they already exist (read-only) - use BEFORE creating one, to avoid 409 conflicts. "
                        + "Pass \"root\" as process_group_id for controller-level services.",
                schema(req("process_group_id", "string"), req("service_type", "string")),
                (exchange, request) -> {
                    final String pgId = stringArg(request, "process_group_id");
                    final String effectivePgId = (pgId != null && pgId.equalsIgnoreCase("root")) ? null : pgId;
                    final String serviceType = stringArg(request, "service_type");
                    final List<JsonNode> matches = client.findControllerServicesByType(effectivePgId, serviceType);

                    final List<Map<String, Object>> simplified = new ArrayList<>();
                    for (final JsonNode svc : matches) {
                        final JsonNode component = svc.path("component");
                        final Map<String, Object> m = new LinkedHashMap<>();
                        m.put("id", component.path("id").asText(null));
                        m.put("name", component.path("name").asText(null));
                        m.put("type", component.path("type").asText(null));
                        m.put("state", component.path("state").asText(null));
                        m.put("version", svc.path("revision").path("version").asLong());
                        simplified.add(m);
                    }
                    final Map<String, Object> result = new LinkedHashMap<>();
                    result.put("count", simplified.size());
                    result.put("services", simplified);
                    result.put("message", "Found " + simplified.size() + " existing service(s) of type " + serviceType);
                    return jsonResult(jacksonMapper, result);
                }
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_flow_health_status",
                "Get comprehensive health status of a process group: processor/service/connection status, recent bulletins, "
                        + "and an overall HEALTHY | DEGRADED | UNHEALTHY assessment.",
                schema(req("pg_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getFlowHealthStatus(stringArg(request, "pg_id")))
        ));

        // ===== FlowFile Queue & Provenance (Debug Tools, read-only) =====
        // Ported from the flowfile-provenance-diagnostics-tools branch of the Python server.

        server.addTool(tool(mcpJsonMapper, auditLog,
                "list_queue_flowfiles",
                "List flowfiles currently sitting in a connection's queue (read-only). Returns up to max_results "
                        + "flowfile summaries (uuid, filename, size, position, how long queued). NiFi itself caps a "
                        + "single listing at 100 flowfiles.",
                schema(req("connection_id", "string"), opt("max_results", "integer")),
                (exchange, request) -> jsonResult(jacksonMapper, client.listQueueFlowfiles(
                        stringArg(request, "connection_id"), intArg(request, "max_results", 100)))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_flowfile_details",
                "Get metadata and attributes for a single queued flowfile (read-only). Get the flowfile_uuid from "
                        + "list_queue_flowfiles() first.",
                schema(req("connection_id", "string"), req("flowfile_uuid", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getFlowfileDetails(
                        stringArg(request, "connection_id"), stringArg(request, "flowfile_uuid")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_flowfile_content",
                "Download the content of a single queued flowfile (read-only). Content is truncated to max_bytes and "
                        + "returned as UTF-8 text when possible, otherwise base64-encoded (check the \"encoding\" field). "
                        + "Get the flowfile_uuid from list_queue_flowfiles() first.",
                schema(req("connection_id", "string"), req("flowfile_uuid", "string"), opt("max_bytes", "integer")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getFlowfileContent(
                        stringArg(request, "connection_id"), stringArg(request, "flowfile_uuid"), intArg(request, "max_bytes", 8192)))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "search_provenance",
                "Search provenance events (read-only) - answers \"where did this flowfile come from\", \"why did it "
                        + "fail\", \"what happened to it\". At least one filter is strongly recommended - an unfiltered "
                        + "search can be slow on a busy NiFi instance. Returns events usable with get_provenance_event_details(). "
                        + "start_date/end_date use NiFi's provenance date format, e.g. \"09/11/2026 00:00:00 UTC\".",
                schema(opt("component_id", "string"), opt("flowfile_uuid", "string"), opt("search_terms", "object"),
                        opt("start_date", "string"), opt("end_date", "string"), opt("max_results", "integer")),
                (exchange, request) -> jsonResult(jacksonMapper, client.searchProvenance(
                        stringMapArg(request, "search_terms"), stringArg(request, "component_id"), stringArg(request, "flowfile_uuid"),
                        stringArg(request, "start_date"), stringArg(request, "end_date"), intArg(request, "max_results", 100)))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_provenance_event_details",
                "Get full details for a single provenance event (read-only): attributes, the component that produced it, "
                        + "and whether its flowfile content can still be downloaded or replayed. Get the event_id from search_provenance().",
                schema(req("event_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getProvenanceEvent(stringArg(request, "event_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_provenance_event_content",
                "Download the flowfile content snapshot associated with a provenance event (read-only). direction is "
                        + "\"input\" or \"output\" - check inputContentAvailable/outputContentAvailable on "
                        + "get_provenance_event_details() first to see which are available.",
                schema(req("event_id", "string"), opt("direction", "string"), opt("max_bytes", "integer")),
                (exchange, request) -> {
                    final String direction = stringArg(request, "direction");
                    return jsonResult(jacksonMapper, client.getProvenanceEventContent(
                            stringArg(request, "event_id"), direction == null ? "output" : direction, intArg(request, "max_bytes", 8192)));
                }
        ));

        // ===== Operational Diagnostics (read-only) =====

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_system_diagnostics",
                "Get JVM/host diagnostics for the NiFi instance (read-only): heap/CPU usage, garbage collection, disk "
                        + "usage for the flowfile/content/provenance repositories, uptime.",
                schema(),
                (exchange, request) -> jsonResult(jacksonMapper, client.getSystemDiagnostics())
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_processor_diagnostics",
                "Get deep diagnostics for a single processor (read-only): thread dumps for any active threads, "
                        + "referenced controller services, and incoming/outgoing connection status. Use this to "
                        + "investigate a stuck processor before resorting to terminate_processor().",
                schema(req("processor_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getProcessorDiagnostics(stringArg(request, "processor_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_cluster_summary",
                "Get cluster status (read-only): whether this NiFi is clustered, and connected/total node counts.",
                schema(),
                (exchange, request) -> jsonResult(jacksonMapper, client.getClusterSummary())
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "list_cluster_nodes",
                "List cluster nodes and their status (read-only): heartbeat, connection state, load. Returns "
                        + "{\"clustered\": false} for a standalone (non-clustered) NiFi instance rather than an error.",
                schema(),
                (exchange, request) -> jsonResult(jacksonMapper, client.listClusterNodes())
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "list_counters",
                "List all NiFi counters (read-only). Counters are lightweight named tallies some processors increment "
                        + "(e.g. records read/written) - useful for monitoring throughput.",
                schema(),
                (exchange, request) -> jsonResult(jacksonMapper, client.listCounters())
        ));

        // --- Flow-as-code: export + diff (read-only / pure - see import_flow_definition and
        // replace_process_group_contents in the write tools for the other half) ---

        server.addTool(tool(mcpJsonMapper, auditLog,
                "export_flow_definition",
                "Download a process group's flow definition as JSON (read-only) - the same content NiFi's own "
                        + "'Download flow definition' button produces (flowContents plus any referenced "
                        + "controller services/parameter contexts). Returns the JSON directly in the tool "
                        + "result: this gateway runs inside the NiFi JVM, not on your machine, so it has no "
                        + "meaningful local disk to save to - save the result yourself wherever you keep "
                        + "flow-as-code (e.g. a git-tracked path). Compare two exports with "
                        + "diff_flow_definitions before reusing one via import_flow_definition or "
                        + "replace_process_group_contents. If process_group_id is omitted, exports the NiFi "
                        + "root process group.",
                schema(opt("process_group_id", "string"), opt("include_referenced_services", "boolean")),
                (exchange, request) -> {
                    String pgId = stringArg(request, "process_group_id");
                    if (pgId == null || pgId.isBlank()) {
                        pgId = client.getRootProcessGroup().path("processGroupFlow").path("id").asText();
                    }
                    return jsonResult(jacksonMapper, client.downloadFlowDefinition(
                            pgId, boolArg(request, "include_referenced_services", false)));
                }
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "diff_flow_definitions",
                "Structurally compare two flow definition JSON documents (as returned by "
                        + "export_flow_definition), ignoring layout noise (position, style, bends). Matches "
                        + "components by identifier when present on both sides, else by a stable key "
                        + "(type+name, or connection endpoints+relationships) - so a flow re-imported into a "
                        + "fresh process group (new identifiers throughout) still diffs sensibly against its "
                        + "own export. Pure comparison, read-only: makes no NiFi API call, both documents must "
                        + "be passed in directly. Use before import_flow_definition or "
                        + "replace_process_group_contents to see exactly what would change.",
                schema(req("flow_a", "object"), req("flow_b", "object"), opt("max_changes", "integer")),
                (exchange, request) -> {
                    final JsonNode a = jsonNodeArg(jacksonMapper, request, "flow_a");
                    final JsonNode b = jsonNodeArg(jacksonMapper, request, "flow_b");
                    final Map<String, Object> diff = FlowDiff.diff(a, b, FlowDiff.DEFAULT_IGNORE_KEYS, intArg(request, "max_changes", 200));
                    return jsonResult(jacksonMapper, diff);
                }
        ));
    }

    // =========================================================================================
    // Write tools (only registered when write operations are enabled)
    // =========================================================================================

    private static void registerWriteTools(final McpSyncServer server, final NiFiApiClient client,
                                            final McpJsonMapper mcpJsonMapper, final ObjectMapper jacksonMapper,
                                            final PhaseGate phaseGate, final DryRunGate dryRunGate,
                                            final AuditLog auditLog) {
        server.addTool(tool(mcpJsonMapper, auditLog,
                "start_processor",
                "Start a processor. **WRITE OPERATION**.",
                schema(req("processor_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.startProcessor(stringArg(request, "processor_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "stop_processor",
                "Stop a processor. **WRITE OPERATION**.",
                schema(req("processor_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.stopProcessor(stringArg(request, "processor_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "create_processor",
                "Create a new processor in a process group. **WRITE OPERATION**.",
                schema(req("process_group_id", "string"), req("processor_type", "string"), req("name", "string"),
                        opt("position_x", "number"), opt("position_y", "number")),
                phaseGate, dryRunGate, PHASE_BUILD,
                (exchange, request) -> jsonResult(jacksonMapper, client.createProcessor(
                        stringArg(request, "process_group_id"), stringArg(request, "processor_type"), stringArg(request, "name"),
                        doubleArg(request, "position_x", 0.0), doubleArg(request, "position_y", 0.0)))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "update_processor_config",
                "Update processor configuration (properties, scheduling strategy, etc.). **WRITE OPERATION**.",
                schema(req("processor_id", "string"), req("version", "integer"), req("config", "object")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.updateProcessor(
                        stringArg(request, "processor_id"), longArg(request, "version"), mapArg(request, "config")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "delete_processor",
                "Delete a processor. **WRITE OPERATION**. If the processor is running, it is stopped automatically "
                        + "first (best-effort, with a short wait) - no need to call stop_processor yourself beforehand.",
                schema(req("processor_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.deleteProcessorSafely(stringArg(request, "processor_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "create_connection",
                "Create a connection between two components. **WRITE OPERATION**. "
                        + "relationships is a comma-separated list, e.g. 'success,failure'. "
                        + "source_type/destination_type: PROCESSOR, INPUT_PORT, OUTPUT_PORT, or FUNNEL.",
                schema(req("process_group_id", "string"), req("source_id", "string"), req("source_type", "string"),
                        req("destination_id", "string"), req("destination_type", "string"), req("relationships", "string")),
                phaseGate, dryRunGate, PHASE_BUILD,
                (exchange, request) -> jsonResult(jacksonMapper, client.createConnection(
                        stringArg(request, "process_group_id"), stringArg(request, "source_id"), stringArg(request, "source_type"),
                        stringArg(request, "destination_id"), stringArg(request, "destination_type"),
                        splitCommaList(stringArg(request, "relationships"))))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "delete_connection",
                "Delete a connection. **WRITE OPERATION**. If the queue has flowfiles, they are dropped automatically "
                        + "first (best-effort, with a short wait; permanently deletes them) - no need to call "
                        + "empty_connection_queue() yourself beforehand.",
                schema(req("connection_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.deleteConnectionSafely(stringArg(request, "connection_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "empty_connection_queue",
                "Drop all flowfiles from a connection's queue. **WRITE OPERATION**. WARNING: permanently deletes flowfiles.",
                schema(req("connection_id", "string")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.emptyConnectionQueue(stringArg(request, "connection_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "enable_controller_service",
                "Enable a controller service. **WRITE OPERATION**.",
                schema(req("service_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.enableControllerService(stringArg(request, "service_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "disable_controller_service",
                "Disable a controller service. **WRITE OPERATION**.",
                schema(req("service_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.disableControllerService(stringArg(request, "service_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "create_controller_service",
                "Create a controller service in a process group. **WRITE OPERATION**. "
                        + "Common types: org.apache.nifi.dbcp.DBCPConnectionPool, org.apache.nifi.json.JsonRecordSetWriter, "
                        + "org.apache.nifi.json.JsonTreeReader, org.apache.nifi.csv.CSVReader, org.apache.nifi.csv.CSVRecordSetWriter, "
                        + "org.apache.nifi.avro.AvroReader, org.apache.nifi.avro.AvroRecordSetWriter.",
                schema(req("process_group_id", "string"), req("service_type", "string"), req("name", "string")),
                phaseGate, dryRunGate, PHASE_BUILD,
                (exchange, request) -> jsonResult(jacksonMapper, client.createControllerService(
                        stringArg(request, "process_group_id"), stringArg(request, "service_type"), stringArg(request, "name")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "update_controller_service_properties",
                "Update controller service properties. **WRITE OPERATION**. Service must be DISABLED to update.",
                schema(req("service_id", "string"), req("version", "integer"), req("properties", "object")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.updateControllerServiceProperties(
                        stringArg(request, "service_id"), longArg(request, "version"), mapArg(request, "properties")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "delete_controller_service",
                "Delete a controller service. **WRITE OPERATION**. Must be unreferenced by any processor. If the "
                        + "service is enabled, it is disabled automatically first (best-effort, with a short wait) - "
                        + "no need to call disable_controller_service() yourself beforehand.",
                schema(req("service_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.deleteControllerServiceSafely(stringArg(request, "service_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "start_new_flow",
                "RECOMMENDED way to start building a flow. **WRITE OPERATION**. Automatically creates a process group "
                        + "for organization (best practice) instead of building directly on root canvas, and returns its ID.",
                schema(req("flow_name", "string"), opt("parent_pg_id", "string")),
                phaseGate, dryRunGate, PHASE_BUILD,
                (exchange, request) -> {
                    final String flowName = stringArg(request, "flow_name");
                    String parentPgId = stringArg(request, "parent_pg_id");
                    if (parentPgId == null || parentPgId.isBlank()) {
                        parentPgId = client.getRootProcessGroup().path("processGroupFlow").path("id").asText();
                    }
                    final JsonNode pg = client.createProcessGroup(parentPgId, flowName, 0.0, 0.0);
                    final Map<String, Object> result = new LinkedHashMap<>();
                    result.put("process_group", pg);
                    result.put("message", "Created process group '" + flowName + "' for your flow");
                    result.put("best_practice", "Flows should always be created in process groups, not on root canvas");
                    result.put("next_steps", List.of(
                            "Create controller services (if needed)",
                            "Add processors to this group",
                            "Connect processors",
                            "Start the flow"));
                    return jsonResult(jacksonMapper, result);
                }
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "create_process_group",
                "Create a process group (folder) for organizing flows. **WRITE OPERATION**. "
                        + "Consider start_new_flow() instead - it follows best practices automatically.",
                schema(req("parent_id", "string"), req("name", "string"), opt("position_x", "number"), opt("position_y", "number")),
                phaseGate, dryRunGate, PHASE_BUILD,
                (exchange, request) -> jsonResult(jacksonMapper, client.createProcessGroup(
                        stringArg(request, "parent_id"), stringArg(request, "name"),
                        doubleArg(request, "position_x", 0.0), doubleArg(request, "position_y", 0.0)))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "update_process_group_name",
                "Rename a process group. **WRITE OPERATION**.",
                schema(req("pg_id", "string"), req("version", "integer"), req("name", "string")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.updateProcessGroup(
                        stringArg(request, "pg_id"), longArg(request, "version"), stringArg(request, "name")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "delete_process_group",
                "Delete a process group. **WRITE OPERATION**. Must be empty (no processors, connections, or child groups) and stopped.",
                schema(req("pg_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.deleteProcessGroup(stringArg(request, "pg_id"), longArg(request, "version")))
        ));

        // --- Flow-as-code: import + replace (see export_flow_definition and diff_flow_definitions
        // in the always-available tools for the read-only/pure half) ---

        server.addTool(tool(mcpJsonMapper, auditLog,
                "import_flow_definition",
                "Create a NEW child process group from a flow definition JSON (as returned by "
                        + "export_flow_definition). **WRITE OPERATION**. Non-destructive: always creates a new "
                        + "process group under parent_process_group_id rather than touching any existing one "
                        + "- the safe way to bring a flow-as-code file into NiFi, e.g. into a sandbox to "
                        + "inspect or diff against the live flow before using replace_process_group_contents "
                        + "on the real target.",
                schema(req("parent_process_group_id", "string"), req("flow_definition", "object"), req("name", "string"),
                        opt("position_x", "number"), opt("position_y", "number")),
                phaseGate, dryRunGate, PHASE_BUILD,
                (exchange, request) -> {
                    final JsonNode flowDefinition = jsonNodeArg(jacksonMapper, request, "flow_definition");
                    return jsonResult(jacksonMapper, client.uploadFlowDefinition(
                            stringArg(request, "parent_process_group_id"), flowDefinition, stringArg(request, "name"),
                            doubleArg(request, "position_x", 0.0), doubleArg(request, "position_y", 0.0)));
                }
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "replace_process_group_contents",
                "Replace an EXISTING process group's entire contents with a flow definition JSON (as returned "
                        + "by export_flow_definition). **WRITE OPERATION - DESTRUCTIVE**. NiFi refuses this if "
                        + "the target group is under version control, or if the new definition would change "
                        + "any processor that is currently running or any controller service that is "
                        + "currently enabled - stop/disable those first, or prefer import_flow_definition into "
                        + "a fresh process group instead. Use diff_flow_definitions first to see exactly what "
                        + "would change.",
                schema(req("pg_id", "string"), req("version", "integer"), req("flow_definition", "object")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> {
                    final JsonNode flowDefinition = jsonNodeArg(jacksonMapper, request, "flow_definition");
                    return jsonResult(jacksonMapper, client.replaceProcessGroupContents(
                            stringArg(request, "pg_id"), longArg(request, "version"), flowDefinition));
                }
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "create_input_port",
                "Create an input port for inter-process-group communication. **WRITE OPERATION**.",
                schema(req("pg_id", "string"), req("name", "string"), opt("position_x", "number"), opt("position_y", "number")),
                phaseGate, dryRunGate, PHASE_BUILD,
                (exchange, request) -> jsonResult(jacksonMapper, client.createInputPort(
                        stringArg(request, "pg_id"), stringArg(request, "name"),
                        doubleArg(request, "position_x", 0.0), doubleArg(request, "position_y", 0.0)))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "create_output_port",
                "Create an output port for inter-process-group communication. **WRITE OPERATION**.",
                schema(req("pg_id", "string"), req("name", "string"), opt("position_x", "number"), opt("position_y", "number")),
                phaseGate, dryRunGate, PHASE_BUILD,
                (exchange, request) -> jsonResult(jacksonMapper, client.createOutputPort(
                        stringArg(request, "pg_id"), stringArg(request, "name"),
                        doubleArg(request, "position_x", 0.0), doubleArg(request, "position_y", 0.0)))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "update_input_port",
                "Rename an input port. **WRITE OPERATION**.",
                schema(req("port_id", "string"), req("version", "integer"), req("name", "string")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.updateInputPort(
                        stringArg(request, "port_id"), longArg(request, "version"), stringArg(request, "name")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "update_output_port",
                "Rename an output port. **WRITE OPERATION**.",
                schema(req("port_id", "string"), req("version", "integer"), req("name", "string")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.updateOutputPort(
                        stringArg(request, "port_id"), longArg(request, "version"), stringArg(request, "name")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "delete_input_port",
                "Delete an input port. **WRITE OPERATION**.",
                schema(req("port_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.deleteInputPort(stringArg(request, "port_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "delete_output_port",
                "Delete an output port. **WRITE OPERATION**.",
                schema(req("port_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.deleteOutputPort(stringArg(request, "port_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "get_parameter_context_details",
                "Get a parameter context with all its parameters. **WRITE-GATED** (matches the original server's grouping).",
                schema(req("context_id", "string")),
                (exchange, request) -> jsonResult(jacksonMapper, client.getParameterContext(stringArg(request, "context_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "create_parameter_context",
                "Create a parameter context for environment-specific configuration. **WRITE OPERATION**. "
                        + "parameters is a JSON array string, e.g. '[{\"name\":\"db.host\",\"value\":\"localhost\",\"sensitive\":false}]'.",
                schema(req("name", "string"), opt("description", "string"), opt("parameters", "string")),
                phaseGate, dryRunGate, PHASE_BUILD,
                (exchange, request) -> {
                    final String description = stringArg(request, "description");
                    final List<Map<String, Object>> parameters = jsonListArg(jacksonMapper, request, "parameters");
                    return jsonResult(jacksonMapper, client.createParameterContext(stringArg(request, "name"),
                            description == null ? "" : description, parameters));
                }
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "update_parameter_context",
                "Update a parameter context. **WRITE OPERATION**. parameters, if given, is a JSON array string as in create_parameter_context.",
                schema(req("context_id", "string"), req("version", "integer"), opt("name", "string"), opt("parameters", "string")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.updateParameterContext(
                        stringArg(request, "context_id"), longArg(request, "version"), stringArg(request, "name"),
                        jsonListArg(jacksonMapper, request, "parameters")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "delete_parameter_context",
                "Delete a parameter context. **WRITE OPERATION**. Must not be referenced by any process groups.",
                schema(req("context_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.deleteParameterContext(stringArg(request, "context_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "start_input_port",
                "Start an input port to enable data flow. **WRITE OPERATION**. Ports are created STOPPED by default.",
                schema(req("port_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.startInputPort(stringArg(request, "port_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "stop_input_port",
                "Stop an input port to disable data flow. **WRITE OPERATION**.",
                schema(req("port_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.stopInputPort(stringArg(request, "port_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "start_output_port",
                "Start an output port to enable data flow. **WRITE OPERATION**. Ports are created STOPPED by default.",
                schema(req("port_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.startOutputPort(stringArg(request, "port_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "stop_output_port",
                "Stop an output port to disable data flow. **WRITE OPERATION**.",
                schema(req("port_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.stopOutputPort(stringArg(request, "port_id"), longArg(request, "version")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "apply_parameter_context_to_process_group",
                "Apply a parameter context to a process group, enabling #{param} syntax in that group's processors. **WRITE OPERATION**.",
                schema(req("pg_id", "string"), req("pg_version", "integer"), req("context_id", "string")),
                phaseGate, dryRunGate, PHASE_MODIFY,
                (exchange, request) -> jsonResult(jacksonMapper, client.applyParameterContextToProcessGroup(
                        stringArg(request, "pg_id"), longArg(request, "pg_version"), stringArg(request, "context_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "start_all_processors_in_group",
                "Start ALL processors in a process group at once (bulk operation, much faster than individually). **WRITE OPERATION**.",
                schema(req("pg_id", "string")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.startAllProcessorsInGroup(stringArg(request, "pg_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "stop_all_processors_in_group",
                "Stop ALL processors in a process group at once (bulk operation, much faster than individually). **WRITE OPERATION**.",
                schema(req("pg_id", "string")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.stopAllProcessorsInGroup(stringArg(request, "pg_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "enable_all_controller_services_in_group",
                "Enable ALL controller services in a process group at once (bulk operation). **WRITE OPERATION**.",
                schema(req("pg_id", "string")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.enableAllControllerServicesInGroup(stringArg(request, "pg_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "terminate_processor",
                "Forcefully terminate a stuck processor's threads. **WRITE OPERATION**. Last resort when normal stop doesn't work: "
                        + "tries a normal stop first, only terminates threads if that fails.",
                schema(req("processor_id", "string"), req("version", "integer")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.terminateProcessor(stringArg(request, "processor_id"), longArg(request, "version")))
        ));

        // Ported from the flowfile-provenance-diagnostics-tools branch of the Python server.
        server.addTool(tool(mcpJsonMapper, auditLog,
                "replay_flowfile_from_provenance",
                "Re-queue a new flowfile from a provenance event's content. **WRITE OPERATION**. Only works if the "
                        + "event's source connection still exists - call get_provenance_event_details() first and check "
                        + "the \"replayAvailable\" field.",
                schema(req("event_id", "string")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.replayFlowfileFromProvenance(stringArg(request, "event_id")))
        ));

        server.addTool(tool(mcpJsonMapper, auditLog,
                "reset_counter",
                "Reset a single NiFi counter's value to 0. **WRITE OPERATION**.",
                schema(req("counter_id", "string")),
                phaseGate, dryRunGate, PHASE_OPERATE,
                (exchange, request) -> jsonResult(jacksonMapper, client.resetCounter(stringArg(request, "counter_id")))
        ));
    }

    // =========================================================================================
    // Tool-building and argument-extraction helpers
    // =========================================================================================

    /** Local functional interface: keeps the exact "exchange" type of the SDK out of our signature. */
    private interface Handler {
        CallToolResult handle(Object exchange, CallToolRequest request) throws Exception;
    }

    /**
     * Phase-gated variant: wraps {@code handler} with a check that the gateway's current
     * {@link NiFiPhase} (from {@code phaseGate}) is in {@code allowedPhases} (ALL always passes),
     * returning an MCP tool error instead of calling through when it isn't.
     */
    private static SyncToolSpecification tool(final McpJsonMapper mcpJsonMapper, final AuditLog auditLog, final String name,
                                                final String description, final String jsonSchema,
                                                final PhaseGate phaseGate, final DryRunGate dryRunGate, final Set<NiFiPhase> allowedPhases,
                                                final Handler handler) {
        return tool(mcpJsonMapper, auditLog, name, description, jsonSchema, (exchange, request) -> {
            final NiFiPhase current = phaseGate.get();
            if (current != NiFiPhase.ALL && !allowedPhases.contains(current)) {
                return CallToolResult.builder()
                        .addTextContent("Phase is set to '" + current + "'. Tool '" + name + "' is only allowed in "
                                + "phase(s): " + allowedPhases + ". Call set_nifi_phase to change it, or with no "
                                + "argument to check the current phase.")
                        .isError(true)
                        .build();
            }
            if (dryRunGate.get()) {
                return CallToolResult.builder()
                        .addTextContent("DRY RUN: would call '" + name + "' with arguments " + request.arguments()
                                + ". No changes were made to NiFi. Call set_dry_run with dry_run=false to execute "
                                + "for real.")
                        .isError(false)
                        .meta(Map.of("dryRun", true))
                        .build();
            }
            return handler.handle(exchange, request);
        });
    }

    private static SyncToolSpecification tool(final McpJsonMapper mcpJsonMapper, final AuditLog auditLog, final String name,
                                               final String description, final String jsonSchema, final Handler handler) {
        final Tool toolDef = Tool.builder(name)
                .description(description)
                .inputSchema(mcpJsonMapper, jsonSchema)
                .build();
        return SyncToolSpecification.builder()
                .tool(toolDef)
                .callHandler((exchange, request) -> {
                    try {
                        final CallToolResult result = handler.handle(exchange, request);
                        auditLog.logCall(name, request.arguments(), outcome(result), errorText(result));
                        return result;
                    } catch (Exception e) {
                        final String message = describeError(e);
                        auditLog.logCall(name, request.arguments(), "error", message);
                        return CallToolResult.builder()
                                .addTextContent("Error: " + message)
                                .isError(true)
                                .build();
                    }
                })
                .build();
    }

    /** Audit-log outcome tag for a successful {@link CallToolResult}: {@code dry_run} when the phase-gated tool()
     * overload short-circuited on {@link DryRunGate}, {@code ok} otherwise. */
    private static String outcome(final CallToolResult result) {
        if (Boolean.TRUE.equals(result.isError())) {
            return "error";
        }
        final Map<String, Object> meta = result.meta();
        return meta != null && Boolean.TRUE.equals(meta.get("dryRun")) ? "dry_run" : "ok";
    }

    private static String errorText(final CallToolResult result) {
        if (!Boolean.TRUE.equals(result.isError()) || result.content() == null || result.content().isEmpty()) {
            return null;
        }
        final Content first = result.content().get(0);
        return first instanceof TextContent textContent ? textContent.text() : null;
    }

    /** One property entry for {@link #schema}: name + JSON Schema type ("string", "integer", "number", "object"). */
    private record Prop(String name, String type, boolean required) {
    }

    private static Prop req(final String name, final String type) {
        return new Prop(name, type, true);
    }

    private static Prop opt(final String name, final String type) {
        return new Prop(name, type, false);
    }

    private static String schema(final Prop... props) {
        final StringBuilder properties = new StringBuilder();
        final StringBuilder required = new StringBuilder();
        for (final Prop p : props) {
            if (!properties.isEmpty()) {
                properties.append(',');
            }
            properties.append('"').append(p.name()).append("\":{\"type\":\"").append(p.type()).append("\"}");
            if (p.required()) {
                if (!required.isEmpty()) {
                    required.append(',');
                }
                required.append('"').append(p.name()).append('"');
            }
        }
        return "{\"type\":\"object\",\"properties\":{" + properties + "}"
                + (required.isEmpty() ? "" : ",\"required\":[" + required + "]") + "}";
    }

    /**
     * Many exceptions that surface here (SSL/TLS handshake failures in particular) have a null
     * {@code getMessage()} on the outermost exception, with the useful text on a cause instead -
     * confirmed while testing this against a real NiFi instance, where an mTLS hostname mismatch
     * otherwise showed up simply as "Error: null". Walk the cause chain and include the
     * exception class name so failures are diagnosable from the tool result alone.
     */
    private static String describeError(final Throwable t) {
        Throwable current = t;
        while (current != null) {
            if (current.getMessage() != null) {
                return current.getClass().getSimpleName() + ": " + current.getMessage();
            }
            current = current.getCause();
        }
        return t.getClass().getSimpleName();
    }

    private static CallToolResult jsonResult(final ObjectMapper jacksonMapper, final Object value) throws Exception {
        final String json = jacksonMapper.writerWithDefaultPrettyPrinter().writeValueAsString(value);
        return CallToolResult.builder()
                .addTextContent(json)
                .isError(false)
                .build();
    }

    private static CallToolResult textResult(final String text) {
        return CallToolResult.builder()
                .addTextContent(text)
                .isError(false)
                .build();
    }

    private static String stringArg(final CallToolRequest request, final String key) {
        final Object v = request.arguments().get(key);
        return v == null ? null : v.toString();
    }

    private static Long longArg(final CallToolRequest request, final String key) {
        final Object v = request.arguments().get(key);
        if (v == null) {
            return null;
        }
        if (v instanceof Number n) {
            return n.longValue();
        }
        return Long.parseLong(v.toString());
    }

    private static int intArg(final CallToolRequest request, final String key, final int defaultValue) {
        final Long v = longArg(request, key);
        return v == null ? defaultValue : v.intValue();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, String> stringMapArg(final CallToolRequest request, final String key) {
        final Object v = request.arguments().get(key);
        if (v == null) {
            return null;
        }
        if (v instanceof Map<?, ?> m) {
            final Map<String, String> result = new LinkedHashMap<>();
            for (final Map.Entry<?, ?> e : m.entrySet()) {
                result.put(String.valueOf(e.getKey()), e.getValue() == null ? null : String.valueOf(e.getValue()));
            }
            return result;
        }
        throw new IllegalArgumentException("Expected '" + key + "' to be a JSON object");
    }

    private static boolean boolArg(final CallToolRequest request, final String key, final boolean defaultValue) {
        final Object v = request.arguments().get(key);
        if (v == null) {
            return defaultValue;
        }
        if (v instanceof Boolean b) {
            return b;
        }
        return Boolean.parseBoolean(v.toString());
    }

    /** Converts a raw JSON-object/array argument (already deserialized by the MCP SDK's own JSON mapper into a
     * Map/List/primitive graph) into a Jackson 2 {@link JsonNode}, for tools that pass whole documents (e.g.
     * flow definitions) rather than scalar fields. */
    private static JsonNode jsonNodeArg(final ObjectMapper jacksonMapper, final CallToolRequest request, final String key) {
        final Object v = request.arguments().get(key);
        if (v == null) {
            throw new IllegalArgumentException("'" + key + "' is required and must be a JSON object");
        }
        return jacksonMapper.valueToTree(v);
    }

    private static double doubleArg(final CallToolRequest request, final String key, final double defaultValue) {
        final Object v = request.arguments().get(key);
        if (v == null) {
            return defaultValue;
        }
        if (v instanceof Number n) {
            return n.doubleValue();
        }
        return Double.parseDouble(v.toString());
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> mapArg(final CallToolRequest request, final String key) {
        final Object v = request.arguments().get(key);
        if (v == null) {
            return Map.of();
        }
        if (v instanceof Map<?, ?> m) {
            return (Map<String, Object>) m;
        }
        throw new IllegalArgumentException("Expected '" + key + "' to be a JSON object");
    }

    private static List<String> splitCommaList(final String value) {
        final List<String> result = new ArrayList<>();
        if (value == null) {
            return result;
        }
        for (final String part : value.split(",")) {
            final String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                result.add(trimmed);
            }
        }
        return result;
    }

    /** Parses a JSON array string argument (as produced by create/update_parameter_context) into a list of maps. */
    private static List<Map<String, Object>> jsonListArg(final ObjectMapper jacksonMapper, final CallToolRequest request, final String key) {
        final String raw = stringArg(request, key);
        if (raw == null || raw.isBlank() || "[]".equals(raw)) {
            return null;
        }
        try {
            return jacksonMapper.readValue(raw, new TypeReference<List<Map<String, Object>>>() {
            });
        } catch (Exception e) {
            throw new IllegalArgumentException("'" + key + "' must be a JSON array string: " + e.getMessage(), e);
        }
    }
}
