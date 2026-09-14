package io.vlombardo.nifi.mcp.gateway;

/**
 * Server-level orchestration guidance, sent once as the MCP {@code instructions} field on
 * {@code initialize} (see {@code McpServer.SyncSpecification#instructions(String)}). Clients that
 * surface this to the model get a standing reminder of how to use this tool set well, instead of
 * relying on it to infer the same points from trial and error across a session.
 *
 * <p>Analogous in spirit to {@code nifi_mcp_server/mcp_instructions.txt} in the Python
 * {@code NiFi-MCP-Server-cloudera} project, but written against this gateway's own tool set
 * (no {@code get_flow_outline}/{@code document_nifi_flow}/flow-as-code tools here) and its own
 * behavior (auto-stop/auto-purge/auto-disable on delete, described below).
 */
public final class McpInstructions {

    private McpInstructions() {
    }

    public static String get() {
        return """
                You are using the NiFi MCP Gateway to inspect and manage an Apache NiFi flow through \
                tools that call this NiFi instance's own REST API. Follow these rules to stay reliable.

                ORCHESTRATION
                - Prefer get_flow_summary or get_flow_health_status for a process group before listing \
                every processor/connection individually - they return counts, states and queue totals \
                in one call.
                - Avoid calling list_processors, list_connections and get_flow_health_status in parallel \
                for the same process group in the same turn; NiFi can return transient errors under \
                concurrent load from a single session.
                - NiFi uses optimistic locking (a "version" on every component's revision). Before any \
                update_*/start_*/stop_*/delete_* call, make sure you have the object's CURRENT version - \
                fetch it with get_processor_details/get_connection_details/get_controller_service_details \
                if you did not just create or list it in this same turn. A stale version fails the write.

                PHASES
                - Write tools are gated by the gateway's current phase (see set_nifi_phase): REVIEW allows none \
                of them, BUILD allows create_* tools, MODIFY allows update_*/delete_* tools, OPERATE allows \
                start_*/stop_*/enable_*/disable_* and other runtime-action tools, ALL (the default) allows every \
                write tool. If a write tool call fails with a phase error, call set_nifi_phase with the phase the \
                error names, or with no argument first if you are unsure what phase is currently active.
                - When the user's request has a clear shape (e.g. "just look around", "build X", "clean up Y", \
                "start/stop Z"), consider calling set_nifi_phase up front to match it - it narrows what a mistaken \
                tool call could do, and costs nothing if the phase is already ALL or already correct.

                DELETE OPERATIONS
                - delete_processor, delete_connection and delete_controller_service handle their most \
                common blocker automatically: a running processor is stopped first, a connection's \
                queued flowfiles are dropped first, an enabled controller service is disabled first. \
                Just call delete_* directly with the object's id and version - no need to call \
                stop_processor / empty_connection_queue / disable_controller_service yourself first.
                - This auto-cleanup is best-effort with a short wait. If the processor doesn't reach \
                STOPPED (or the service DISABLED, or the queue empty) in time, the delete still fails \
                with NiFi's own error - check_connection_queue or get_processor_state can tell you why.

                BUILDING FLOWS
                - Use start_new_flow to create a dedicated process group before adding processors, \
                rather than building directly on the root canvas.
                - After creating a connection, use get_connection_details if you are unsure which \
                relationships a processor actually exposes.
                - get_best_practices_guide() and get_recommended_workflow(flow_type) cover common \
                patterns (e.g. ingestion, ETL, Kafka pipelines) in more detail than this block.
                """;
    }
}
