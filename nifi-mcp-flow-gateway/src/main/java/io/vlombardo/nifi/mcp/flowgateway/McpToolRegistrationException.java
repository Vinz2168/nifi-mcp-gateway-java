package io.vlombardo.nifi.mcp.flowgateway;

/**
 * Thrown by {@link McpServerService#registerTool} when the requested tool name is already
 * registered - two {@code McpToolRequest} processors configured with the same Tool Name is a flow
 * design error and should fail {@code onScheduled} loudly, not silently overwrite one tool with
 * the other.
 */
public class McpToolRegistrationException extends Exception {

    public McpToolRegistrationException(final String message) {
        super(message);
    }
}
