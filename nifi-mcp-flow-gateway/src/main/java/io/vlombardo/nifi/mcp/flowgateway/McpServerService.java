package io.vlombardo.nifi.mcp.flowgateway;

import org.apache.nifi.controller.ControllerService;

/**
 * Hosts the embedded MCP server (Jetty + McpSyncServer) and mediates between MCP tool calls
 * arriving from a client and the NiFi flow that fulfills them. Conceptually the tool-aware
 * counterpart of {@code StandardHttpContextMap}: {@link McpToolRequest} registers a tool here and
 * polls for invocations (mirrors {@code HandleHttpRequest}'s relationship to the context map);
 * {@code McpToolResponse} completes an invocation once the flow has produced a result (mirrors
 * {@code HandleHttpResponse}).
 *
 * <p>One instance of the implementation hosts exactly one MCP server (one bind address/port);
 * every {@link McpToolRequest} in the flow that references it contributes one tool to that same
 * server's tool list. Registration is dynamic: tools appear/disappear from {@code tools/list} as
 * the processors that own them start/stop, there is no separate config file to keep in sync -
 * the tool's own flow, wired on the canvas between an {@link McpToolRequest} and its matching
 * {@code McpToolResponse}, is the only place its behavior is defined.
 *
 * <p>Threading contract: the {@code tools/call} handler an implementation registers with the MCP
 * SDK for each tool (internal to the implementation, not part of this interface) blocks - up to
 * its configured timeout - until some thread, normally {@code McpToolResponse}'s
 * {@code onTrigger}, calls {@link #completeInvocation} with the same correlation id, or the
 * timeout elapses. Implementations must make {@link #pollInvocation}/{@link #completeInvocation}
 * safe to call concurrently from many processor threads (across NiFi's scheduling thread pool)
 * and many concurrent MCP client calls.
 *
 * <p>On a NiFi cluster, {@link #pollInvocation} and {@link #completeInvocation} may run on
 * different nodes if a load-balanced connection sits between {@link McpToolRequest} and
 * {@code McpToolResponse}. {@link #localNodeAddress} exists so {@link McpToolRequest} can stamp
 * an invocation's originating node onto the FlowFile it emits, and {@link #completeInvocation}
 * can hand the result back to that node when it isn't the one completing the flow.
 */
public interface McpServerService extends ControllerService {

    /**
     * Registers a tool, making it appear in the MCP server's {@code tools/list}. Called from
     * {@code McpToolRequest.onScheduled}. Registering a name that is already registered (e.g. two
     * {@code McpToolRequest} processors configured with the same Tool Name) must fail loudly
     * rather than silently overwrite - two processors silently fighting over one tool name is a
     * flow design error, not a runtime condition to paper over.
     *
     * @param toolName         unique MCP tool name, exactly as an MCP client will call it
     * @param description      shown to the MCP client / model as the tool's description
     * @param inputSchemaJson  raw JSON Schema string for the tool's input
     * @param outputSchemaJson raw JSON Schema string describing the shape of a successful
     *                         response, or {@code null}/blank to declare no output schema (the
     *                         MCP client then only sees the response as unstructured text, same
     *                         as if this parameter didn't exist). When present, the response JSON
     *                         completed via {@link #completeInvocation} with {@code structuredContent}
     *                         true should be a JSON object matching this schema.
     * @throws McpToolRegistrationException if {@code toolName} is already registered
     */
    void registerTool(String toolName, String description, String inputSchemaJson, String outputSchemaJson)
            throws McpToolRegistrationException;

    /**
     * Removes a tool so it no longer appears in {@code tools/list}. Called from
     * {@code McpToolRequest.onStopped}. Any invocation already {@link #pollInvocation}-ed but not
     * yet completed at that point should be failed immediately (see {@link #completeInvocation})
     * rather than left to time out - the processor that would have completed it is stopping.
     */
    void deregisterTool(String toolName);

    /**
     * Blocks (up to {@code maxWaitMillis}) waiting for the next MCP invocation of {@code toolName},
     * for {@code McpToolRequest.onTrigger} to poll in a loop - the same shape as
     * {@code HandleHttpRequest} polling its {@code HttpContextMap}. Returns {@code null} on
     * timeout with no invocation (a normal, expected outcome each scheduling tick, not an error).
     */
    McpToolInvocation pollInvocation(String toolName, long maxWaitMillis) throws InterruptedException;

    /**
     * This node's own address, as another cluster node would use it to reach back here - not
     * necessarily the same as the configured bind address (which may be {@code 0.0.0.0} or
     * {@code 127.0.0.1}). {@code McpToolRequest} reads this once per invocation and writes it onto
     * the FlowFile it emits, so whichever node later completes the flow knows where to send the
     * result if it isn't itself.
     */
    String localNodeAddress();

    /**
     * Completes a pending invocation, unblocking the MCP client call that produced it. Called from
     * {@code McpToolResponse.onTrigger} with the FlowFile's {@code mcp.correlation.id} and
     * {@code mcp.origin.node} attributes and its content as {@code responseJson}. Completing an id
     * that is unknown (already completed, already timed out, or never issued by this service) must
     * not throw - by the time the flow gets around to responding, the client side may already have
     * given up; that is a normal race, not a processor failure.
     *
     * @param originNode        the value {@link McpToolRequest} read from {@link #localNodeAddress}
     *                          when it emitted this invocation's FlowFile - identifies which node
     *                          is actually blocked waiting for this result. Blank/unknown is treated
     *                          as "assume local" rather than failing the call outright.
     * @param structuredContent if true, {@code responseJson} is also sent back as the MCP result's
     *                          {@code structuredContent} (in addition to the same JSON as plain
     *                          text, for MCP clients that don't read structured content) - meant
     *                          for tools registered with an output schema via {@link #registerTool},
     *                          though nothing here enforces that the two actually match.
     */
    void completeInvocation(String correlationId, String originNode, String responseJson, boolean isError,
                             boolean structuredContent);
}
