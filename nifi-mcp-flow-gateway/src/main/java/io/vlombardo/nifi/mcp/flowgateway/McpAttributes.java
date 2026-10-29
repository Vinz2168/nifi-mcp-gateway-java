package io.vlombardo.nifi.mcp.flowgateway;

/**
 * FlowFile attribute names shared between {@link McpToolRequest} (which writes them onto the
 * FlowFile it emits for an incoming invocation) and {@link McpToolResponse} (which reads them
 * back off the FlowFile that carries the flow's answer). Kept in one place so the two processors
 * can never drift apart on the attribute name a flow wired between them depends on - a literal
 * string duplicated in two files is exactly the kind of thing that silently rots when only one
 * copy gets renamed.
 */
final class McpAttributes {

    /**
     * Correlates a FlowFile emitted by {@link McpToolRequest} with the {@link McpToolResponse}
     * invocation that completes it - the value is the id {@link McpServerService#pollInvocation}
     * handed out via {@link McpToolInvocation#correlationId()}, and {@link McpToolResponse} reads
     * it back to call {@link McpServerService#completeInvocation}.
     */
    static final String CORRELATION_ID = "mcp.correlation.id";

    /** Name of the MCP tool this invocation came from, as registered via {@link McpServerService#registerTool}. */
    static final String TOOL_NAME = "mcp.tool.name";

    /**
     * The cluster node that received the MCP call, as reported by
     * {@link McpServerService#localNodeIdentifier} - absent when NiFi is not clustered. Only that
     * node can complete the invocation.
     */
    static final String ORIGIN_NODE = "mcp.origin.node";

    private McpAttributes() {
    }
}
