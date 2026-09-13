package io.vlombardo.nifi.mcp.gateway.flowguide;

/**
 * A single piece of information needed from the user to build a given {@link FlowTemplate}.
 * Ported 1:1 from the Python {@code FlowRequirement} dataclass in
 * {@code ../NiFi-MCP-Server-cloudera/src/nifi_mcp_server/flow_builder.py}.
 */
public record FlowRequirement(
        String name,
        String description,
        boolean required,
        String defaultValue,
        String example
) {
    public static FlowRequirement of(final String name, final String description, final String example) {
        return new FlowRequirement(name, description, true, null, example);
    }

    public static FlowRequirement optional(final String name, final String description, final String example) {
        return new FlowRequirement(name, description, false, null, example);
    }

    public static FlowRequirement withDefault(final String name, final String description, final String defaultValue, final String example) {
        return new FlowRequirement(name, description, true, defaultValue, example);
    }
}
