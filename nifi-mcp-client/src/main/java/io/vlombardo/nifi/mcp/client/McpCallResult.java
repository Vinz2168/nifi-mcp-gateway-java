package io.vlombardo.nifi.mcp.client;

/**
 * Outcome of a single MCP request.
 *
 * @param resultJson            the full result object as JSON, exactly as received
 * @param text                  all text parts of the result concatenated with newlines (tool content,
 *                              resource contents or prompt messages); empty if there are none
 * @param isError               the tool-level {@code isError} flag; always false for non-tool requests
 * @param structuredContentJson the tool's {@code structuredContent} as JSON, or {@code null} when the
 *                              server sent none; always null for non-tool requests
 */
public record McpCallResult(String resultJson, String text, boolean isError, String structuredContentJson) {

    public McpCallResult(final String resultJson, final String text, final boolean isError) {
        this(resultJson, text, isError, null);
    }
}
