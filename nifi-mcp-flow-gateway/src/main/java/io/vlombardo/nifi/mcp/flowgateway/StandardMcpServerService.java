package io.vlombardo.nifi.mcp.flowgateway;

import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.json.jackson3.JacksonMcpJsonMapper;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpStatelessServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.server.McpStatelessSyncServer;
import io.modelcontextprotocol.server.transport.HttpServletStatelessServerTransport;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.ServerCapabilities;
import io.modelcontextprotocol.spec.McpSchema.Tool;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnDisabled;
import org.apache.nifi.annotation.lifecycle.OnEnabled;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.controller.ConfigurationContext;
import org.apache.nifi.processor.util.StandardValidators;
import org.eclipse.jetty.ee11.servlet.ServletContextHandler;
import org.eclipse.jetty.ee11.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;

/**
 * Single-node-by-default implementation of {@link McpServerService}: embeds Jetty + an MCP server
 * and the {@link McpInvocationRegistry} correlation bookkeeping in one Controller Service, since on
 * one node there is no network hop between "server" and "client" to justify splitting them.
 *
 * <p>{@code onEnabled}/{@code onDisabled} bootstrap and tear down the same Jetty + MCP server
 * pair a ReportingTask would build in {@code onScheduled}/{@code onStopped}, but as a Controller
 * Service lifecycle instead, so this one instance can be shared by multiple
 * {@code McpToolRequest}/{@code McpToolResponse} processors across the flow via
 * {@code identifiesControllerService} - the reason this is a Controller Service and not a
 * ReportingTask in the first place.
 *
 * <p>Tools are added/removed from the live {@code McpStatelessSyncServer} dynamically as
 * {@code McpToolRequest} instances start/stop - there is no static tool list built once at
 * startup; "what tools exist" is simply "which {@code McpToolRequest} processors are currently
 * running".
 *
 * <p><b>Clustering.</b> The MCP endpoint is stateless ({@link HttpServletStatelessServerTransport}):
 * there is no {@code initialize} handshake to remember and no {@code Mcp-Session-Id}, so every
 * {@code tools/call} is a self-contained HTTP POST that any node can accept - a load balancer in
 * front of the cluster needs no sticky sessions. The response, however, is still written onto the
 * HTTP connection of the node that accepted the call, so {@link McpToolResponse} must run on that
 * same node: the connections between {@link McpToolRequest} and {@link McpToolResponse} must not
 * be load-balanced. This is the same constraint {@code HandleHttpRequest}/{@code HandleHttpResponse}
 * have with {@code StandardHttpContextMap}; {@link McpToolResponse} routes a FlowFile it cannot
 * match to a locally pending invocation to {@code failure} instead of dropping it silently.
 */
@Tags({"mcp", "model context protocol", "ai", "agent", "flow-tool"})
@CapabilityDescription("Hosts an embedded, stateless MCP server (Streamable HTTP, no sessions) and mediates "
        + "request/response correlation between MCP tool calls and the NiFi flow that fulfills them, via "
        + "McpToolRequest and McpToolResponse processors. On a cluster any node can accept a tools/call, but "
        + "the McpToolResponse that completes it must run on the same node that received it, so the "
        + "connections between McpToolRequest and McpToolResponse must not be load-balanced.")
public class StandardMcpServerService extends AbstractControllerService implements McpServerService {

    public static final PropertyDescriptor MCP_BIND_ADDRESS = new PropertyDescriptor.Builder()
            .name("mcp-bind-address")
            .displayName("MCP Server Bind Address")
            .description("Network interface the embedded MCP server binds to. Use 127.0.0.1 to restrict "
                    + "access to processes on the same host - the common case for local development.")
            .required(true)
            .defaultValue("127.0.0.1")
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final PropertyDescriptor MCP_HTTP_PORT = new PropertyDescriptor.Builder()
            .name("mcp-http-port")
            .displayName("MCP Server Port")
            .description("TCP port the embedded MCP server listens on.")
            .required(true)
            .defaultValue("8979")
            .addValidator(StandardValidators.PORT_VALIDATOR)
            .build();

    public static final PropertyDescriptor INVOCATION_TIMEOUT_MILLIS = new PropertyDescriptor.Builder()
            .name("invocation-timeout-millis")
            .displayName("Invocation Timeout (ms)")
            .description("How long an MCP tools/call request waits for McpToolResponse to complete it "
                    + "before this service returns a timeout error to the MCP client. Must comfortably "
                    + "exceed the slowest flow this service fronts.")
            .required(true)
            .defaultValue("30000")
            .addValidator(StandardValidators.POSITIVE_LONG_VALIDATOR)
            .build();

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS = List.of(MCP_BIND_ADDRESS, MCP_HTTP_PORT,
            INVOCATION_TIMEOUT_MILLIS);

    private final McpInvocationRegistry registry = new McpInvocationRegistry();

    private volatile Server jettyServer;
    private volatile McpStatelessSyncServer mcpServer;
    private volatile McpJsonMapper mcpJsonMapper;
    private volatile long invocationTimeoutMillis;

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @OnEnabled
    public void onEnabled(final ConfigurationContext context) throws Exception {
        final String bindAddress = context.getProperty(MCP_BIND_ADDRESS).getValue();
        final int port = context.getProperty(MCP_HTTP_PORT).asInteger();
        invocationTimeoutMillis = context.getProperty(INVOCATION_TIMEOUT_MILLIS).asLong();

        mcpJsonMapper = new JacksonMcpJsonMapper(tools.jackson.databind.json.JsonMapper.builder().build());

        final HttpServletStatelessServerTransport transport =
                HttpServletStatelessServerTransport.builder()
                        .messageEndpoint("/mcp")
                        .jsonMapper(mcpJsonMapper)
                        .build();

        mcpServer = McpServer.sync(transport)
                .serverInfo("nifi-mcp-flow-service", "0.1.0")
                .instructions("Each tool here is backed directly by a NiFi flow. Calling a tool emits a "
                        + "FlowFile for that flow to process and blocks for its response - there is no "
                        + "phase gate and no NiFi-object model involved here.")
                .jsonMapper(mcpJsonMapper)
                .capabilities(ServerCapabilities.builder().tools(true).build())
                .build();
        // No tools registered yet at this point - McpToolRequest instances add their own via
        // registerTool() as they start, independently of this service's own lifecycle.

        jettyServer = new Server();

        final ServletContextHandler handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
        handler.setContextPath("/");
        handler.addServlet(new ServletHolder(transport), "/mcp/*");
        jettyServer.setHandler(handler);

        final ServerConnector connector = new ServerConnector(jettyServer);
        connector.setHost(bindAddress);
        connector.setPort(port);
        jettyServer.addConnector(connector);

        jettyServer.start();

        getLogger().info("MCP Server Service listening on {}:{}/mcp", new Object[]{bindAddress, port});
    }

    @OnDisabled
    public void onDisabled() throws Exception {
        if (mcpServer != null) {
            mcpServer.close();
            mcpServer = null;
        }
        if (jettyServer != null) {
            jettyServer.stop();
            jettyServer = null;
        }
    }

    @Override
    public String localNodeIdentifier() {
        return getNodeTypeProvider().getCurrentNode().orElse(null);
    }

    @Override
    public void registerTool(final String toolName, final String description, final String inputSchemaJson,
                              final String outputSchemaJson) throws McpToolRegistrationException {
        try {
            registry.registerToolQueue(toolName);
        } catch (final IllegalStateException e) {
            throw new McpToolRegistrationException(e.getMessage());
        }

        // Tool.builder(String) is deprecated in mcp-core 2.0.1 in favor of the no-arg builder()
        // plus .name(...) - unlike McpToolRegistrar in the (untouched) ReportingTask module, which
        // still uses the deprecated form.
        final Tool.Builder toolBuilder = Tool.builder()
                .name(toolName)
                .description(description)
                .inputSchema(mcpJsonMapper, inputSchemaJson);
        final boolean hasOutputSchema = outputSchemaJson != null && !outputSchemaJson.isBlank();
        if (hasOutputSchema) {
            toolBuilder.outputSchema(mcpJsonMapper, outputSchemaJson);
        }
        final Tool toolDef = toolBuilder.build();

        final SyncToolSpecification spec = SyncToolSpecification.builder()
                .tool(toolDef)
                .callHandler((transportContext, request) -> handleToolCall(toolName, hasOutputSchema, request.arguments()))
                .build();

        mcpServer.addTool(spec);
    }

    /**
     * Body of a tool's {@code callHandler}, pulled out of {@link #registerTool} so a test can
     * drive it directly instead of only through a live MCP SDK round-trip. Package-private (not
     * private) for that same reason - {@code StandardMcpServerServiceTest} calls it directly.
     */
    CallToolResult handleToolCall(final String toolName, final boolean hasOutputSchema,
                                   final Map<String, Object> arguments) {
        try {
            final McpInvocationRegistry.Enqueued enqueued = registry.enqueue(toolName, arguments);
            final McpInvocationRegistry.InvocationResult result =
                    registry.awaitResult(enqueued.correlationId(), enqueued.future(), invocationTimeoutMillis);

            // The MCP SDK itself enforces (outside this callHandler, after it returns) that a
            // tool with an output schema must produce structuredContent, and turns the call into
            // an MCP-level error if it doesn't. That enforcement is invisible to NiFi - the flow
            // behind McpToolRequest/McpToolResponse already completed successfully by the time
            // the SDK rejects the result - so warn here too, proactively, while we still know
            // which tool and why.
            if (hasOutputSchema && !result.structuredContent()) {
                getLogger().warn("Tool '{}' declares an output schema but its McpToolResponse completed "
                        + "this invocation with Structured Content disabled - the MCP client will see "
                        + "this call as an error (missing structured content), even though the NiFi "
                        + "flow itself completed without error.", new Object[]{toolName});
            }

            final CallToolResult.Builder resultBuilder = CallToolResult.builder()
                    .addTextContent(result.responseJson())
                    .isError(result.isError());
            if (result.structuredContent()) {
                // Per the MCP spec, a tool with a declared output schema should still carry the
                // same result as plain text too, for clients that only read unstructured content
                // - addTextContent above already covers that.
                resultBuilder.structuredContent(mcpJsonMapper, result.responseJson());
            }
            return resultBuilder.build();
        } catch (final TimeoutException e) {
            getLogger().warn("Tool '{}' did not respond within {}ms - no McpToolResponse completed "
                    + "this invocation in time.", new Object[]{toolName, invocationTimeoutMillis});
            return CallToolResult.builder()
                    .addTextContent("Error: tool '" + toolName + "' did not respond within "
                            + invocationTimeoutMillis + "ms")
                    .isError(true)
                    .build();
        } catch (final Exception e) {
            // Reaches here e.g. when Structured Content is enabled but the FlowFile content
            // isn't valid JSON, or isn't a JSON object - CallToolResult.Builder's
            // structuredContent(...) call above throws, caught right here, unlike the
            // hasOutputSchema check above which catches a *different*, SDK-side failure.
            getLogger().warn("Tool '{}' invocation failed: {}", new Object[]{toolName, describeError(e)});
            return CallToolResult.builder().addTextContent("Error: " + describeError(e)).isError(true).build();
        }
    }

    @Override
    public void deregisterTool(final String toolName) {
        // McpStatelessSyncServer.removeTool(String) confirmed against mcp-core 2.0.1 (javap on the actual
        // jar) - mirrors addTool(SyncToolSpecification) as assumed, no signature surprises here.
        mcpServer.removeTool(toolName);
        registry.deregisterToolQueue(toolName);
    }

    @Override
    public McpToolInvocation pollInvocation(final String toolName, final long maxWaitMillis) throws InterruptedException {
        return registry.poll(toolName, maxWaitMillis);
    }

    @Override
    public boolean completeInvocation(final String correlationId, final String responseJson, final boolean isError,
                                      final boolean structuredContent) {
        return registry.complete(correlationId, responseJson, isError, structuredContent);
    }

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
}
