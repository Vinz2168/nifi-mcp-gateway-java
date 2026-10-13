package io.vlombardo.nifi.mcp.client;

/**
 * The request never produced an MCP result: connection/transport failure, JSON-RPC error,
 * timeout, or arguments that are not a JSON object. Distinct from a tool reporting
 * {@code isError=true}, which is a normal {@link McpCallResult}.
 */
public class McpClientException extends Exception {

    public McpClientException(final String message) {
        super(message);
    }

    public McpClientException(final String message, final Throwable cause) {
        super(message, cause);
    }
}
