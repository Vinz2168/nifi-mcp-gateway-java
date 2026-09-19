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
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnDisabled;
import org.apache.nifi.annotation.lifecycle.OnEnabled;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.controller.ConfigurationContext;
import org.apache.nifi.distributed.cache.client.DistributedMapCacheClient;
import org.apache.nifi.distributed.cache.client.Deserializer;
import org.apache.nifi.distributed.cache.client.Serializer;
import org.apache.nifi.processor.util.StandardValidators;
import org.eclipse.jetty.ee11.servlet.ServletContextHandler;
import org.eclipse.jetty.ee11.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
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
 * Javadoc. Setting {@link #CLUSTER_CACHE_CLIENT} closes that gap for the "wrong node finished the
 * flow" case: {@link #completeInvocation} falls back to publishing the result into the shared
 * cache when nothing was pending locally, and the {@code tools/call} handler polls that same cache
 * between slices of its wait. It does not, and cannot, make the MCP endpoint itself reachable from
 * every node - whichever node accepted the client's connection is still the only one that can
 * write the response onto it. Leaving the property unset keeps this service's behavior exactly as
 * it was before cluster support existed: single {@code future.get(timeout)}, no cache traffic.
 */
@Tags({"mcp", "model context protocol", "ai", "agent", "flow-tool"})
@CapabilityDescription("Hosts an embedded MCP server (Streamable HTTP) and mediates request/response "
        + "correlation between MCP tool calls and the NiFi flow that fulfills them, via McpToolRequest "
        + "and McpToolResponse processors. Single-node by default: a tools/call can only be completed by "
        + "the node that received it, unless an optional Cluster Cache Client is configured to hand "
        + "results back across nodes (see property description).")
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

    public static final PropertyDescriptor CLUSTER_CACHE_CLIENT = new PropertyDescriptor.Builder()
            .name("cluster-cache-client")
            .displayName("Cluster Cache Client (optional)")
            .description("Optional DistributedMapCacheClient used to hand a tool's result across NiFi "
                    + "cluster nodes when the node that completes the flow isn't the one that received the "
                    + "original MCP call (e.g. a load-balanced connection between McpToolRequest and "
                    + "McpToolResponse). Leave unset for single-node deployments, or when downstream "
                    + "connections are never load-balanced across nodes - this service then behaves exactly "
                    + "as it does without this property, with no cache traffic and no extra cost. Any "
                    + "controller service implementing DistributedMapCacheClient works, including the "
                    + "built-in DistributedMapCacheClientService pointed at a DistributedMapCacheServer, or "
                    + "a third-party (e.g. Redis-backed) implementation of the same interface.")
            .required(false)
            .identifiesControllerService(DistributedMapCacheClient.class)
            .build();

    public static final PropertyDescriptor CLUSTER_RESULT_POLL_INTERVAL_MILLIS = new PropertyDescriptor.Builder()
            .name("cluster-result-poll-interval-millis")
            .displayName("Cluster Result Poll Interval (ms)")
            .description("Only used when Cluster Cache Client is set. How often a tools/call that hasn't "
                    + "completed locally yet checks the shared cache for a result published by a different "
                    + "cluster node, while waiting out its Invocation Timeout.")
            .required(true)
            .defaultValue("250")
            .addValidator(StandardValidators.POSITIVE_LONG_VALIDATOR)
            .dependsOn(CLUSTER_CACHE_CLIENT)
            .build();

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS = List.of(MCP_BIND_ADDRESS, MCP_HTTP_PORT,
            INVOCATION_TIMEOUT_MILLIS, CLUSTER_CACHE_CLIENT, CLUSTER_RESULT_POLL_INTERVAL_MILLIS);

    private static final Serializer<String> STRING_SERIALIZER =
            (value, out) -> out.write(value.getBytes(StandardCharsets.UTF_8));
    // A cache miss comes back as a zero-length byte array, not null (confirmed against the real
    // MapCacheClientService/MapCacheServer wire protocol, not just nifi-api's Deserializer
    // Javadoc) - treating only null as "absent" let an empty array through to readTree(""),
    // which parses as a valid-but-fieldless node instead of failing loudly, so
    // node.get("responseJson") returned null and .asText() NPE'd instead of pollRemoteResult
    // correctly reporting "nothing published yet".
    private static final Deserializer<String> STRING_DESERIALIZER =
            input -> (input == null || input.length == 0) ? null : new String(input, StandardCharsets.UTF_8);

    private final ObjectMapper jacksonMapper = new ObjectMapper();
    private final McpInvocationRegistry registry = new McpInvocationRegistry();

    private volatile Server jettyServer;
    private volatile McpSyncServer mcpServer;
    private volatile McpJsonMapper mcpJsonMapper;
    private volatile long invocationTimeoutMillis;
    private volatile DistributedMapCacheClient clusterCacheClient;
    private volatile long clusterPollIntervalMillis;

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @OnEnabled
    public void onEnabled(final ConfigurationContext context) throws Exception {
        final String bindAddress = context.getProperty(MCP_BIND_ADDRESS).getValue();
        final int port = context.getProperty(MCP_HTTP_PORT).asInteger();
        invocationTimeoutMillis = context.getProperty(INVOCATION_TIMEOUT_MILLIS).asLong();
        // asControllerService(...) on an unconfigured optional property returns null - the standard
        // NiFi idiom for "this dependency wasn't wired", no need to check getValue() first.
        clusterCacheClient = context.getProperty(CLUSTER_CACHE_CLIENT).asControllerService(DistributedMapCacheClient.class);
        clusterPollIntervalMillis = context.getProperty(CLUSTER_RESULT_POLL_INTERVAL_MILLIS).asLong();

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

        final ServletContextHandler handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
        handler.setContextPath("/");
        handler.addServlet(new ServletHolder(transportProvider), "/mcp/*");

        jettyServer = new Server();
        final ServerConnector connector = new ServerConnector(jettyServer);
        connector.setHost(bindAddress);
        connector.setPort(port);
        jettyServer.addConnector(connector);
        jettyServer.setHandler(handler);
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
     * drive it directly instead of only through a live MCP SDK round-trip - in particular to
     * exercise the cluster-cache fallback path below without a real second NiFi node. Package-
     * private (not private) for that same reason - {@code StandardMcpServerServiceTest} calls it
     * directly.
     */
    CallToolResult handleToolCall(final String toolName, final boolean hasOutputSchema,
                                   final Map<String, Object> arguments) {
        try {
            final McpInvocationRegistry.Enqueued enqueued = registry.enqueue(toolName, arguments);
            final McpInvocationRegistry.InvocationResult result = clusterCacheClient == null
                    ? registry.awaitResult(enqueued.correlationId(), enqueued.future(), invocationTimeoutMillis)
                    : registry.awaitResult(enqueued.correlationId(), enqueued.future(), invocationTimeoutMillis,
                            () -> pollRemoteResult(enqueued.correlationId()), clusterPollIntervalMillis);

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
    public void completeInvocation(final String correlationId, final String responseJson, final boolean isError,
                                    final boolean structuredContent) {
        final boolean completedLocally = registry.complete(correlationId, responseJson, isError, structuredContent);
        if (!completedLocally && clusterCacheClient != null) {
            // Nothing pending in this node's own registry - either this correlation id belongs to
            // an invocation that started on a different cluster node, or it already timed out
            // locally. Publishing it either way is harmless: a late publish for a timed-out
            // invocation just sits in the cache until DistributedMapCacheServer's own eviction
            // reclaims it (see class Javadoc - no TTL bookkeeping here on purpose).
            publishRemoteResult(correlationId, responseJson, isError, structuredContent);
        }
    }

    /**
     * Checked once per wait slice by {@link #handleToolCall} when Cluster Cache Client is set.
     * Package-private for {@code StandardMcpServerServiceTest}, same reason as {@link #handleToolCall}.
     */
    McpInvocationRegistry.InvocationResult pollRemoteResult(final String correlationId) {
        try {
            final String json = clusterCacheClient.get(remoteResultKey(correlationId), STRING_SERIALIZER, STRING_DESERIALIZER);
            if (json == null) {
                return null;
            }
            clusterCacheClient.remove(remoteResultKey(correlationId), STRING_SERIALIZER);
            final JsonNode node = jacksonMapper.readTree(json);
            return new McpInvocationRegistry.InvocationResult(node.get("responseJson").asText(),
                    node.get("isError").asBoolean(), node.get("structuredContent").asBoolean());
        } catch (final IOException e) {
            getLogger().warn("Failed reading cross-node MCP result for correlation id {}: {}",
                    new Object[]{correlationId, describeError(e)});
            return null;
        }
    }

    /** Called from {@link #completeInvocation} when this node has nothing pending locally. */
    private void publishRemoteResult(final String correlationId, final String responseJson, final boolean isError,
                                      final boolean structuredContent) {
        try {
            final String json = jacksonMapper.writeValueAsString(Map.of(
                    "responseJson", responseJson, "isError", isError, "structuredContent", structuredContent));
            clusterCacheClient.put(remoteResultKey(correlationId), json, STRING_SERIALIZER, STRING_SERIALIZER);
        } catch (final IOException e) {
            getLogger().warn("Failed publishing cross-node MCP result for correlation id {}: {}",
                    new Object[]{correlationId, describeError(e)});
        }
    }

    private static String remoteResultKey(final String correlationId) {
        return "mcp-result:" + correlationId;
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
