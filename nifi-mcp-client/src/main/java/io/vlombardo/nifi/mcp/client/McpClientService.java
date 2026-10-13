package io.vlombardo.nifi.mcp.client;

import org.apache.nifi.controller.ControllerService;

/**
 * A live MCP client session towards one remote MCP server, shared by every processor that
 * references the same controller service instance - the client-side mirror of the flow gateway's
 * {@code McpServerService}.
 *
 * <p>Deliberately SDK-agnostic: arguments go in as JSON text and results come back as JSON text,
 * so processors (and their tests) never touch MCP Java SDK types, and the JSON written to
 * FlowFiles is exactly what the server put on the wire.
 *
 * <p>Implementations must be thread-safe: one session is shared by all concurrent tasks of all
 * referencing processors.
 */
public interface McpClientService extends ControllerService {

    /**
     * {@code tools/call}. A tool that ran but reported failure is NOT an exception - it comes back
     * with {@link McpCallResult#isError()} set, exactly as the protocol models it.
     *
     * @param argumentsJson JSON object text; {@code null} or blank means no arguments
     * @throws McpClientException transport, protocol or argument-parsing failure
     */
    McpCallResult callTool(String toolName, String argumentsJson) throws McpClientException;

    /** {@code tools/list}, following pagination; returns {@code {"tools":[...]}}. */
    String listTools() throws McpClientException;

    /** {@code resources/list}, following pagination; returns {@code {"resources":[...]}}. */
    String listResources() throws McpClientException;

    /** {@code resources/read}; returns the full ReadResourceResult as JSON. */
    McpCallResult readResource(String uri) throws McpClientException;

    /** {@code prompts/list}, following pagination; returns {@code {"prompts":[...]}}. */
    String listPrompts() throws McpClientException;

    /**
     * {@code prompts/get}.
     *
     * @param argumentsJson JSON object of string values; {@code null} or blank means no arguments
     */
    McpCallResult getPrompt(String promptName, String argumentsJson) throws McpClientException;

    /** {@code name/version} the remote server reported during initialize, for provenance/attributes. */
    String serverDescription();
}
