package io.vlombardo.nifi.mcp.gateway.flowguide;

import java.util.List;

/**
 * Template for building a specific type of NiFi flow. Ported 1:1 from the Python
 * {@code FlowTemplate} dataclass in
 * {@code ../NiFi-MCP-Server-cloudera/src/nifi_mcp_server/flow_builder.py}.
 */
public record FlowTemplate(
        String name,
        String description,
        List<FlowRequirement> requirements,
        List<String> processorTypes
) {
}
