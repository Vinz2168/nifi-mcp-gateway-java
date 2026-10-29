package io.vlombardo.nifi.mcp.flowgateway;

import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;

/**
 * Sink-like counterpart to {@link McpToolRequest}: completes the MCP invocation a flow was handed
 * as a FlowFile, unblocking whichever MCP client call is still parked in
 * {@code StandardMcpServerService}'s {@code awaitResult}. Content is read as the response the MCP
 * client sees; the correlation id attribute (written by {@code McpToolRequest}, read here under
 * the same name via {@link McpAttributes#CORRELATION_ID}) says which invocation this FlowFile
 * answers.
 *
 * <p>Mirrors {@code HandleHttpResponse}'s relationship to {@code HttpContextMap}: that processor
 * completes an HTTP response by correlation id read off a FlowFile attribute; this one completes
 * an MCP {@code tools/call} response the same way, one attribute lookup and one
 * {@link McpServerService#completeInvocation} call, no different in kind from writing back to an
 * HTTP client - the "client" here just happens to be an MCP call blocked inside a controller
 * service instead of a socket.
 *
 * <p>A missing or empty correlation id attribute is a flow design error (a FlowFile drifted here
 * without ever having gone through a matching {@code McpToolRequest}, or something stripped the
 * attribute along the way) - it is routed to {@code failure} without ever calling
 * {@link McpServerService#completeInvocation}, since there is no invocation to complete. It is
 * deliberately not a {@link ProcessException}: fatal-ing the processor over one bad FlowFile would
 * also stop it from completing every other invocation currently in flight through it.
 */
@Tags({"mcp", "model context protocol", "ai", "agent", "flow-tool"})
@CapabilityDescription("Completes an MCP tool invocation started by a matching McpToolRequest: reads the "
        + "FlowFile's content as the response and its correlation id attribute to identify which pending "
        + "MCP call to unblock, then calls back into the configured MCP Server Service. Must run on the same cluster "
        + "node as the McpToolRequest that started the invocation, so connections between the two must not "
        + "be load-balanced. FlowFiles that cannot be matched to a pending invocation are routed to failure.")
public class McpToolResponse extends AbstractProcessor {

    public static final PropertyDescriptor MCP_SERVER_SERVICE = new PropertyDescriptor.Builder()
            .name("mcp-server-service")
            .displayName("MCP Server Service")
            .description("The McpServerService this response is completed against. Must be the same "
                    + "controller service instance the matching McpToolRequest registered its tool on.")
            .required(true)
            .identifiesControllerService(McpServerService.class)
            .build();

    public static final PropertyDescriptor CORRELATION_ID_ATTRIBUTE = new PropertyDescriptor.Builder()
            .name("correlation-id-attribute")
            .displayName("Correlation ID Attribute")
            .description("Name of the FlowFile attribute holding the correlation id that identifies which "
                    + "pending MCP invocation to complete. Defaults to the same attribute name McpToolRequest "
                    + "writes (" + McpAttributes.CORRELATION_ID + ") - change this only if something between "
                    + "the two processors renames it.")
            .required(true)
            .defaultValue(McpAttributes.CORRELATION_ID)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final PropertyDescriptor IS_ERROR_ATTRIBUTE = new PropertyDescriptor.Builder()
            .name("is-error-attribute")
            .displayName("Is Error Attribute")
            .description("Name of the FlowFile attribute, if present, marking this response as an MCP tool "
                    + "error (isError=true in the tools/call result) rather than a successful result. Read as "
                    + "a boolean; missing or unparseable is treated as false, so flows that never set it "
                    + "always produce a successful response.")
            .required(true)
            .defaultValue("mcp.is.error")
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final PropertyDescriptor STRUCTURED_CONTENT = new PropertyDescriptor.Builder()
            .name("structured-content")
            .displayName("Structured Content")
            .description("If true, the FlowFile's content is sent back as the MCP result's structuredContent "
                    + "(in addition to the same JSON as plain text, for MCP clients that only read unstructured "
                    + "content) - it must then be a JSON object, matching the shape declared in the matching "
                    + "McpToolRequest's Output Schema property. If false (default), the response is sent as "
                    + "plain text only, and there is no requirement for it to be a JSON object at all.")
            .required(true)
            .defaultValue("false")
            .allowableValues("true", "false")
            .build();

    public static final Relationship SUCCESS = new Relationship.Builder()
            .name("success")
            .description("A FlowFile is routed here once its MCP invocation has been completed.")
            .build();

    public static final Relationship FAILURE = new Relationship.Builder()
            .name("failure")
            .description("Routed here when the correlation id attribute is missing or empty, or when no "
                    + "invocation with that id is pending on this node - it already timed out, or the FlowFile "
                    + "was load-balanced away from the node that received the MCP call.")
            .build();

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS =
            List.of(MCP_SERVER_SERVICE, CORRELATION_ID_ATTRIBUTE, IS_ERROR_ATTRIBUTE, STRUCTURED_CONTENT);

    private static final Set<Relationship> RELATIONSHIPS = Set.of(SUCCESS, FAILURE);

    private volatile McpServerService serverService;
    private volatile String correlationIdAttributeName;
    private volatile String isErrorAttributeName;
    private volatile boolean structuredContent;

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @Override
    public Set<Relationship> getRelationships() {
        return RELATIONSHIPS;
    }

    @OnScheduled
    public void onScheduled(final ProcessContext context) {
        serverService = context.getProperty(MCP_SERVER_SERVICE).asControllerService(McpServerService.class);
        correlationIdAttributeName = context.getProperty(CORRELATION_ID_ATTRIBUTE).getValue();
        isErrorAttributeName = context.getProperty(IS_ERROR_ATTRIBUTE).getValue();
        structuredContent = context.getProperty(STRUCTURED_CONTENT).asBoolean();
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        final String correlationId = flowFile.getAttribute(correlationIdAttributeName);
        if (correlationId == null || correlationId.isEmpty()) {
            getLogger().error("FlowFile {} is missing the '{}' attribute; routing to failure without "
                    + "completing any MCP invocation", new Object[]{flowFile, correlationIdAttributeName});
            session.transfer(flowFile, FAILURE);
            return;
        }

        final String responseJson;
        try (InputStream in = session.read(flowFile)) {
            responseJson = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (final IOException e) {
            // The FlowFile itself is unreadable - same reasoning as McpToolRequest's own failure
            // path: tell the still-blocked MCP caller rather than leaving it to time out, then
            // surface the failure on the processor too since this is a genuine I/O problem, not
            // an expected flow-design condition like a missing attribute.
            serverService.completeInvocation(correlationId, "{\"error\":\"" + describeError(e) + "\"}", true, false);
            throw new ProcessException("Failed to read MCP response FlowFile content", e);
        }

        final boolean isError = Boolean.parseBoolean(flowFile.getAttribute(isErrorAttributeName));

        if (!serverService.completeInvocation(correlationId, responseJson, isError, structuredContent)) {
            // Same outcome as HandleHttpResponse with no matching HTTP context: the MCP caller
            // already timed out, or the FlowFile reached a different cluster node than the one
            // holding the call (a load-balanced connection upstream of this processor).
            final String originNode = flowFile.getAttribute(McpAttributes.ORIGIN_NODE);
            final String localNode = serverService.localNodeIdentifier();
            if (originNode != null && localNode != null && !originNode.equals(localNode)) {
                getLogger().warn("MCP invocation {} was received by node {} but its FlowFile reached node {} - "
                        + "connections between McpToolRequest and McpToolResponse must not be load-balanced; "
                        + "routing {} to failure", new Object[]{correlationId, originNode, localNode, flowFile});
            } else {
                getLogger().warn("No pending MCP invocation for correlation id {} - it may have timed out; "
                        + "routing {} to failure", new Object[]{correlationId, flowFile});
            }
            session.transfer(flowFile, FAILURE);
            return;
        }
        session.transfer(flowFile, SUCCESS);
        session.getProvenanceReporter().send(flowFile, "mcp-tool-response://" + correlationId, true);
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
