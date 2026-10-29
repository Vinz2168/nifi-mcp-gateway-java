package io.vlombardo.nifi.mcp.flowgateway;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.annotation.lifecycle.OnStopped;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.Validator;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;

import java.util.List;
import java.util.Set;

/**
 * Source-like processor that exposes a single MCP tool, backed by an {@link McpServerService}.
 * Registers the tool ({@code onScheduled}) on the shared MCP server, then on every {@code onTrigger}
 * polls that service for the next pending invocation and - if one is waiting - emits it as a
 * FlowFile onto {@code success}: content is the tool call's arguments as a JSON object, and the
 * {@code mcp.correlation.id} attribute is what a downstream {@code McpToolResponse} processor
 * later reads to complete the call.
 *
 * <p>The tool's name, description and input schema live here as processor properties, and "which
 * flow handles this tool" is simply "whatever this processor's {@code success} relationship is
 * connected to" - no separate config file or URL/path to keep in sync with the flow.
 *
 * <p>Mirrors {@code HandleHttpRequest}'s relationship to {@code HttpContextMap}: this processor
 * does the polling, the controller service does the correlation bookkeeping and the blocking on
 * the MCP client's side.
 */
@Tags({"mcp", "model context protocol", "ai", "agent", "flow-tool"})
@CapabilityDescription("Exposes one MCP tool backed by this flow: registers the tool on the configured "
        + "MCP Server Service, then emits one FlowFile per incoming tool call for the rest of the flow "
        + "to process. Pair with McpToolResponse (sharing the same correlation id attribute) to complete "
        + "the call synchronously.")
public class McpToolRequest extends AbstractProcessor {

    public static final PropertyDescriptor MCP_SERVER_SERVICE = new PropertyDescriptor.Builder()
            .name("mcp-server-service")
            .displayName("MCP Server Service")
            .description("The McpServerService this tool is registered on and polled from. All "
                    + "McpToolRequest/McpToolResponse processors that should share one MCP server "
                    + "(one bind address/port) must reference the same controller service instance.")
            .required(true)
            .identifiesControllerService(McpServerService.class)
            .build();

    public static final PropertyDescriptor TOOL_NAME = new PropertyDescriptor.Builder()
            .name("tool-name")
            .displayName("Tool Name")
            .description("Unique MCP tool name, exactly as an MCP client will call it. Must be unique "
                    + "across every McpToolRequest sharing the same MCP Server Service - registration "
                    + "fails onScheduled otherwise.")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final PropertyDescriptor TOOL_DESCRIPTION = new PropertyDescriptor.Builder()
            .name("tool-description")
            .displayName("Tool Description")
            .description("Shown to the MCP client / model as the tool's description - the main signal "
                    + "it uses to decide when to call this tool, so make it specific about what the "
                    + "flow behind it actually does.")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final PropertyDescriptor INPUT_SCHEMA = new PropertyDescriptor.Builder()
            .name("input-schema")
            .displayName("Input Schema (JSON Schema)")
            .description("Raw JSON Schema object describing this tool's arguments, e.g. "
                    + "{\"type\":\"object\",\"properties\":{\"path\":{\"type\":\"string\"}},\"required\":[\"path\"]}.")
            .required(true)
            .defaultValue("{\"type\":\"object\"}")
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final PropertyDescriptor OUTPUT_SCHEMA = new PropertyDescriptor.Builder()
            .name("output-schema")
            .displayName("Output Schema (JSON Schema)")
            .description("Raw JSON Schema object describing the shape of a successful response, e.g. "
                    + "{\"type\":\"object\",\"properties\":{\"result\":{\"type\":\"string\"}},\"required\":[\"result\"]}. "
                    + "Optional - leave unset for tools whose response is fine as unstructured text. When set, it is "
                    + "shown to the MCP client in tools/list, and pairs with McpToolResponse's Structured Content "
                    + "property: that property is what actually makes a given response conform to this schema, this "
                    + "property only advertises the shape - nothing here validates the two agree.")
            .required(false)
            .addValidator(Validator.VALID)
            .build();

    public static final PropertyDescriptor POLL_TIMEOUT_MILLIS = new PropertyDescriptor.Builder()
            .name("poll-timeout-millis")
            .displayName("Poll Timeout (ms)")
            .description("How long each onTrigger call blocks waiting for a tool invocation before "
                    + "returning empty-handed. Keep this comfortably under the processor's own run "
                    + "schedule / the scheduler's expectations - it is not the MCP call's own timeout, "
                    + "which is configured on the MCP Server Service.")
            .required(true)
            .defaultValue("1000")
            .addValidator(StandardValidators.POSITIVE_LONG_VALIDATOR)
            .build();

    public static final Relationship SUCCESS = new Relationship.Builder()
            .name("success")
            .description("A FlowFile is routed here for every incoming MCP tool call, one per call.")
            .build();

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS =
            List.of(MCP_SERVER_SERVICE, TOOL_NAME, TOOL_DESCRIPTION, INPUT_SCHEMA, OUTPUT_SCHEMA, POLL_TIMEOUT_MILLIS);

    private static final Set<Relationship> RELATIONSHIPS = Set.of(SUCCESS);

    private final ObjectMapper mapper = new ObjectMapper();

    private volatile McpServerService serverService;
    private volatile String toolName;
    private volatile long pollTimeoutMillis;

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @Override
    public Set<Relationship> getRelationships() {
        return RELATIONSHIPS;
    }

    @OnScheduled
    public void onScheduled(final ProcessContext context) throws McpToolRegistrationException {
        serverService = context.getProperty(MCP_SERVER_SERVICE).asControllerService(McpServerService.class);
        toolName = context.getProperty(TOOL_NAME).getValue();
        pollTimeoutMillis = context.getProperty(POLL_TIMEOUT_MILLIS).asLong();

        final String description = context.getProperty(TOOL_DESCRIPTION).getValue();
        final String inputSchemaJson = context.getProperty(INPUT_SCHEMA).getValue();
        final String outputSchemaJson = context.getProperty(OUTPUT_SCHEMA).getValue();

        serverService.registerTool(toolName, description, inputSchemaJson, outputSchemaJson);
        getLogger().info("Registered MCP tool '{}' on {}", new Object[]{toolName, serverService});
    }

    @OnStopped
    public void onStopped() {
        if (serverService != null && toolName != null) {
            serverService.deregisterTool(toolName);
            getLogger().info("Deregistered MCP tool '{}'", new Object[]{toolName});
        }
        serverService = null;
        toolName = null;
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        final McpToolInvocation invocation;
        try {
            invocation = serverService.pollInvocation(toolName, pollTimeoutMillis);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }

        if (invocation == null) {
            // Normal on every tick where no MCP client is currently calling this tool - not an
            // error, and not worth logging at anything above trace/debug.
            context.yield();
            return;
        }

        FlowFile flowFile = session.create();
        try {
            final String argumentsJson = mapper.writeValueAsString(invocation.arguments());
            flowFile = session.write(flowFile, out -> out.write(argumentsJson.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        } catch (final Exception e) {
            // The invocation is already dequeued from the service; if we can't turn it into a
            // FlowFile, fail it immediately rather than leaving the MCP caller to time out with
            // no useful error.
            session.remove(flowFile);
            serverService.completeInvocation(invocation.correlationId(),
                    "{\"error\":\"" + describeError(e) + "\"}", true, false);
            throw new ProcessException("Failed to materialize MCP invocation as a FlowFile", e);
        }

        flowFile = session.putAttribute(flowFile, McpAttributes.CORRELATION_ID, invocation.correlationId());
        flowFile = session.putAttribute(flowFile, McpAttributes.TOOL_NAME, invocation.toolName());
        final String originNode = serverService.localNodeIdentifier();
        if (originNode != null) {
            flowFile = session.putAttribute(flowFile, McpAttributes.ORIGIN_NODE, originNode);
        }
        session.transfer(flowFile, SUCCESS);
        session.getProvenanceReporter().receive(flowFile, "mcp-tool://" + toolName);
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
