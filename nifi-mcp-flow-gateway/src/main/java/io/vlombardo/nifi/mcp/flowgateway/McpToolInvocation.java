package io.vlombardo.nifi.mcp.flowgateway;

import java.util.Map;

/**
 * One pending MCP tool invocation, handed from {@link McpServerService#pollInvocation} to
 * {@code McpToolRequest.onTrigger}, which turns it into a FlowFile: {@code arguments} become the
 * FlowFile's content as a JSON object, and {@code correlationId} becomes the
 * {@link McpAttributes#CORRELATION_ID} attribute that {@code McpToolResponse} later reads to
 * complete this same invocation via {@link McpServerService#completeInvocation}.
 */
public record McpToolInvocation(
        String correlationId,
        String toolName,
        Map<String, Object> arguments
) {
}
