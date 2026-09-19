package io.vlombardo.nifi.mcp.flowgateway;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.json.jackson3.JacksonMcpJsonMapper;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.server.transport.HttpServletStreamableServerTransportProvider;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.ServerCapabilities;
import io.modelcontextprotocol.spec.McpSchema.Tool;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnDisabled;
import org.apache.nifi.annotation.lifecycle.OnEnabled;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.controller.ConfigurationContext;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.ssl.SSLContextProvider;
import org.eclipse.jetty.ee11.servlet.ServletContextHandler;
import org.eclipse.jetty.ee11.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.handler.ContextHandlerCollection;
import org.eclipse.jetty.util.ssl.SslContextFactory;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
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
 * <p>Tools are added/removed from the live {@code McpSyncServer} dynamically as
 * {@code McpToolRequest} instances start/stop - there is no static tool list built once at
 * startup; "what tools exist" is simply "which {@code McpToolRequest} processors are currently
 * running".
 *
 * <p><b>Optional cluster mode.</b> On a NiFi cluster, only the node that received a given
 * {@code tools/call} can complete it locally, because only that node holds the open MCP
 * connection and the pending {@code CompletableFuture} - see {@link McpInvocationRegistry}'s
 * Javadoc. Setting {@link #INTERNAL_SSL_CONTEXT_SERVICE} closes that gap: {@link McpToolRequest}
 * stamps the emitting node's own address (see {@link #localNodeAddress}) onto every invocation's
 * FlowFile, and if {@link #completeInvocation} finds nothing pending locally for a given
 * correlation id, it pushes the result directly to that node's own copy of this service over a
 * second, mutually-authenticated Jetty connector - no shared cache, no polling. It does not, and
 * cannot, make the public MCP endpoint itself reachable from every node - whichever node accepted
 * the client's connection is still the only one that can write the response onto it; this only
 * gets the result to that node instead of the call timing out. Leaving the property unset keeps
 * this service's behavior exactly as it was before cluster support existed: one Jetty connector,
 * a single blocking {@code future.get(timeout)}, no second port opened.
 */
@Tags({"mcp", "model context protocol", "ai", "agent", "flow-tool"})
@CapabilityDescription("Hosts an embedded MCP server (Streamable HTTP) and mediates request/response "
        + "correlation between MCP tool calls and the NiFi flow that fulfills them, via McpToolRequest "
        + "and McpToolResponse processors. Single-node by default: a tools/call can only be completed by "
        + "the node that received it, unless an optional Internal SSL Context Service is configured to "
        + "push results back across nodes (see property description).")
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

    public static final PropertyDescriptor THIS_NODE_ADDRESS = new PropertyDescriptor.Builder()
            .name("this-node-address")
            .displayName("This Node's Address")
            .description("The address other cluster nodes would use to reach this one - what "
                    + "McpToolRequest stamps onto each invocation's FlowFile so a completion elsewhere "
                    + "in the cluster knows where to push the result. Defaults to the JVM's own "
                    + "hostname, which is normally correct without changing it; only single-node "
                    + "deployments can safely ignore this property entirely.")
            .required(true)
            .defaultValue("${hostname()}")
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final PropertyDescriptor INTERNAL_SSL_CONTEXT_SERVICE = new PropertyDescriptor.Builder()
            .name("internal-ssl-context-service")
            .displayName("Internal SSL Context Service (optional)")
            .description("Optional SSLContextService/SSLContextProvider used to secure a second, "
                    + "internal-only Jetty connector that other cluster nodes push a tool's result to "
                    + "when the node that completes the flow isn't the one that received the original "
                    + "MCP call (e.g. a load-balanced connection between McpToolRequest and "
                    + "McpToolResponse). The connector requires a client certificate trusted by this "
                    + "service's truststore for every request - point it at the same keystore/truststore "
                    + "already securing this NiFi cluster's own inter-node traffic to restrict pushes to "
                    + "other cluster nodes. Leave unset for single-node deployments, or when downstream "
                    + "connections are never load-balanced across nodes - this service then behaves "
                    + "exactly as it does without this property, with no second port opened.")
            .required(false)
            .identifiesControllerService(SSLContextProvider.class)
            .build();

    public static final PropertyDescriptor INTERNAL_COMPLETION_PORT = new PropertyDescriptor.Builder()
            .name("internal-completion-port")
            .displayName("Internal Completion Port")
            .description("Only used when Internal SSL Context Service is set. TCP port the internal, "
                    + "mutually-authenticated connector listens on for cross-node result pushes - must be "
                    + "the same port number on every node, since a node pushes to another node's address "
                    + "on this same port.")
            .required(true)
            .defaultValue("8980")
            .addValidator(StandardValidators.PORT_VALIDATOR)
            .dependsOn(INTERNAL_SSL_CONTEXT_SERVICE)
            .build();

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS = List.of(MCP_BIND_ADDRESS, MCP_HTTP_PORT,
            INVOCATION_TIMEOUT_MILLIS, THIS_NODE_ADDRESS, INTERNAL_SSL_CONTEXT_SERVICE, INTERNAL_COMPLETION_PORT);

    private static final String INTERNAL_COMPLETION_PATH = "/mcp-internal/complete";

    private final ObjectMapper jacksonMapper = new ObjectMapper();
    private final McpInvocationRegistry registry = new McpInvocationRegistry();

    private volatile Server jettyServer;
    private volatile McpSyncServer mcpServer;
    private volatile McpJsonMapper mcpJsonMapper;
    private volatile long invocationTimeoutMillis;
    private volatile String localNodeAddress;
    private volatile int internalCompletionPort;
    private volatile HttpClient internalHttpClient;

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @OnEnabled
    public void onEnabled(final ConfigurationContext context) throws Exception {
        final String bindAddress = context.getProperty(MCP_BIND_ADDRESS).getValue();
        final int port = context.getProperty(MCP_HTTP_PORT).asInteger();
        invocationTimeoutMillis = context.getProperty(INVOCATION_TIMEOUT_MILLIS).asLong();
        localNodeAddress = context.getProperty(THIS_NODE_ADDRESS).evaluateAttributeExpressions().getValue();
        // asControllerService(...) on an unconfigured optional property returns null - the standard
        // NiFi idiom for "this dependency wasn't wired", no need to check getValue() first.
        final SSLContextProvider internalSslContextService =
                context.getProperty(INTERNAL_SSL_CONTEXT_SERVICE).asControllerService(SSLContextProvider.class);

        mcpJsonMapper = new JacksonMcpJsonMapper(tools.jackson.databind.json.JsonMapper.builder().build());

        final HttpServletStreamableServerTransportProvider transportProvider =
                HttpServletStreamableServerTransportProvider.builder()
                        .mcpEndpoint("/mcp")
                        .jsonMapper(mcpJsonMapper)
                        .build();

        mcpServer = McpServer.sync(transportProvider)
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

        final ServletContextHandler publicHandler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
        publicHandler.setContextPath("/");
        publicHandler.addServlet(new ServletHolder(transportProvider), "/mcp/*");

        final ServerConnector publicConnector = new ServerConnector(jettyServer);
        publicConnector.setHost(bindAddress);
        publicConnector.setPort(port);
        jettyServer.addConnector(publicConnector);

        if (internalSslContextService == null) {
            internalHttpClient = null;
            jettyServer.setHandler(publicHandler);
        } else {
            final int configuredInternalPort = context.getProperty(INTERNAL_COMPLETION_PORT).asInteger();
            internalCompletionPort = configuredInternalPort;
            publicConnector.setName("public");
            publicHandler.setVirtualHosts(List.of("@public"));

            final SslContextFactory.Server sslFactory = new SslContextFactory.Server();
            sslFactory.setSslContext(internalSslContextService.createContext());
            sslFactory.setNeedClientAuth(true);

            final ServerConnector internalConnector = new ServerConnector(jettyServer, sslFactory);
            internalConnector.setHost(bindAddress);
            internalConnector.setPort(configuredInternalPort);
            internalConnector.setName("internal");
            jettyServer.addConnector(internalConnector);

            final ServletContextHandler internalHandler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
            internalHandler.setContextPath("/");
            internalHandler.addServlet(new ServletHolder(new InternalCompletionServlet()), INTERNAL_COMPLETION_PATH);
            internalHandler.setVirtualHosts(List.of("@internal"));

            jettyServer.setHandler(new ContextHandlerCollection(publicHandler, internalHandler));

            internalHttpClient = HttpClient.newBuilder()
                    .sslContext(internalSslContextService.createContext())
                    .connectTimeout(Duration.ofSeconds(5))
                    .build();
        }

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
        if (internalHttpClient != null) {
            internalHttpClient.close();
            internalHttpClient = null;
        }
    }

    @Override
    public String localNodeAddress() {
        return localNodeAddress;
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
                .callHandler((exchange, request) -> handleToolCall(toolName, hasOutputSchema, request.arguments()))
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
        // McpSyncServer.removeTool(String) confirmed against mcp-core 2.0.1 (javap on the actual
        // jar) - mirrors addTool(SyncToolSpecification) as assumed, no signature surprises here.
        mcpServer.removeTool(toolName);
        registry.deregisterToolQueue(toolName);
    }

    @Override
    public McpToolInvocation pollInvocation(final String toolName, final long maxWaitMillis) throws InterruptedException {
        return registry.poll(toolName, maxWaitMillis);
    }

    @Override
    public void completeInvocation(final String correlationId, final String originNode, final String responseJson,
                                    final boolean isError, final boolean structuredContent) {
        final boolean completedLocally = registry.complete(correlationId, responseJson, isError, structuredContent);
        if (!completedLocally && internalHttpClient != null && originNode != null && !originNode.isBlank()) {
            // Nothing pending in this node's own registry - either this correlation id belongs to
            // an invocation that started on a different cluster node (originNode says which one),
            // or it already timed out locally (in which case the push below lands on a node with
            // nothing left waiting for it either - a harmless no-op, not an error).
            pushCompletionToNode(originNode, correlationId, responseJson, isError, structuredContent);
        }
    }

    /** Called from {@link #completeInvocation} when this node has nothing pending locally. */
    private void pushCompletionToNode(final String targetNode, final String correlationId, final String responseJson,
                                       final boolean isError, final boolean structuredContent) {
        try {
            final String json = jacksonMapper.writeValueAsString(Map.of(
                    "correlationId", correlationId, "responseJson", responseJson,
                    "isError", isError, "structuredContent", structuredContent));
            final HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create("https://" + targetNode + ":" + internalCompletionPort + INTERNAL_COMPLETION_PATH))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                    .build();
            internalHttpClient.send(request, HttpResponse.BodyHandlers.discarding());
        } catch (final IOException e) {
            getLogger().warn("Failed pushing completion for correlation id {} to node {}: {}",
                    new Object[]{correlationId, targetNode, describeError(e)});
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Receives a push from another cluster node's {@link #pushCompletionToNode} and completes the
     * invocation locally - the counterpart, on the origin node, to that method.
     */
    private final class InternalCompletionServlet extends HttpServlet {
        @Override
        protected void doPost(final HttpServletRequest req, final HttpServletResponse resp) throws IOException {
            final String body = new String(req.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            try {
                // Catches both a malformed body (JsonProcessingException, a checked IOException -
                // NOT a RuntimeException, easy to miss) and a well-formed-but-incomplete one (a
                // missing field's get(...) returns null, and .asText()/.asBoolean() on that NPEs) -
                // either way this is a bad request, not a server error, and Jetty's default
                // uncaught-exception handling would otherwise turn it into a 500 with a stack trace
                // in the response body (confirmed by actually sending malformed JSON at this
                // endpoint - see README/article for the live cluster test this came from).
                final JsonNode node = jacksonMapper.readTree(body);
                registry.complete(node.get("correlationId").asText(), node.get("responseJson").asText(),
                        node.get("isError").asBoolean(), node.get("structuredContent").asBoolean());
                resp.setStatus(HttpServletResponse.SC_NO_CONTENT);
            } catch (final Exception e) {
                getLogger().warn("Failed to process an internal completion push: {}", new Object[]{describeError(e)});
                resp.setStatus(HttpServletResponse.SC_BAD_REQUEST);
            }
        }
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
