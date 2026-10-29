package io.vlombardo.nifi.mcp.flowgateway;

import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Smoke test for the real (non-fake) implementation: exercises the actual Jetty + MCP server
 * bootstrap, not just the in-memory {@link McpInvocationRegistry} logic already covered by
 * {@link McpInvocationRegistryTest}.
 *
 * <p>Uses {@link McpToolRequest} only as a throwaway host processor for
 * {@link TestRunner#addControllerService} - it is never scheduled or triggered here.
 */
class StandardMcpServerServiceTest {

    private TestRunner runner;
    private StandardMcpServerService service;
    private int port;

    @BeforeEach
    void setUp() throws InitializationException, IOException {
        runner = TestRunners.newTestRunner(McpToolRequest.class);
        service = new StandardMcpServerService();
        runner.addControllerService("mcp-server-service", service);

        // Bind address/timeout are left at their defaults; only the port is overridden to an
        // ephemeral one so this test never flakes on "address already in use" against whatever
        // is running on the project's documented default (8979) on the machine running it.
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        runner.setProperty(service, StandardMcpServerService.MCP_HTTP_PORT, String.valueOf(port));
    }

    @AfterEach
    void tearDown() {
        if (runner.isControllerServiceEnabled(service)) {
            runner.disableControllerService(service);
        }
    }

    @Test
    void onEnabledDoesNotThrowWithDefaultProperties() {
        assertDoesNotThrow(() -> runner.enableControllerService(service));
        assertTrue(runner.isControllerServiceEnabled(service));
    }

    @Test
    void registerToolFollowedByDeregisterToolLeavesNoPendingException() throws McpToolRegistrationException {
        runner.enableControllerService(service);

        service.registerTool("echo", "Echoes its input back", "{\"type\":\"object\"}", null);
        assertDoesNotThrow(() -> service.deregisterTool("echo"));
    }

    @Test
    void registerToolWithAnOutputSchemaDoesNotThrow() throws McpToolRegistrationException {
        runner.enableControllerService(service);

        // Exercises Tool.Builder.outputSchema(McpJsonMapper, String) against the real mcp-core
        // SDK, not just the fake used by McpToolRequestTest.
        assertDoesNotThrow(() -> service.registerTool("echo", "Echoes its input back",
                "{\"type\":\"object\"}", "{\"type\":\"object\",\"properties\":{\"text\":{\"type\":\"string\"}}}"));
        service.deregisterTool("echo");
    }

    @Test
    void completeInvocationOnALocallyPendingInvocationUnblocksTheCaller()
            throws McpToolRegistrationException, InterruptedException {
        runner.enableControllerService(service);
        service.registerTool("echo", "Echoes its input back", "{\"type\":\"object\"}", null);

        final Thread caller = new Thread(() -> service.handleToolCall("echo", false, Map.of("text", "hi")));
        caller.start();
        final McpToolInvocation invocation = service.pollInvocation("echo", 1000);
        assertTrue(invocation != null, "handleToolCall should have enqueued an invocation for the caller to pick up");

        assertTrue(service.completeInvocation(invocation.correlationId(), "{\"text\":\"hi\"}", false, false));
        caller.join(2000);

        assertFalse(caller.isAlive(), "handleToolCall should have returned once completeInvocation resolved it");
    }

    @Test
    void localNodeIdentifierIsNullWhenNotClustered() {
        runner.enableControllerService(service);

        assertNull(service.localNodeIdentifier());
    }

    @Test
    void completeInvocationWithNoPendingInvocationReturnsFalse() {
        runner.enableControllerService(service);

        assertFalse(service.completeInvocation("no-such-correlation-id", "{\"text\":\"hi\"}", false, false));
    }

    /**
     * The endpoint is stateless: a client can call tools/list and tools/call as independent POSTs,
     * without an initialize handshake or an Mcp-Session-Id header - which is what lets any cluster
     * node behind a load balancer accept any call.
     */
    @Test
    void toolsListAndToolsCallWorkWithoutInitializeOrSessionId() throws Exception {
        runner.enableControllerService(service);
        service.registerTool("echo", "Echoes its input back", "{\"type\":\"object\"}", null);

        final Thread flow = new Thread(() -> {
            try {
                final McpToolInvocation invocation = service.pollInvocation("echo", 5000);
                if (invocation != null) {
                    service.completeInvocation(invocation.correlationId(), "{\"echoed\":\"hi\"}", false, false);
                }
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        flow.start();

        try (HttpClient client = HttpClient.newHttpClient()) {
            final HttpResponse<String> list = post(client,
                    "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\"}");
            assertEquals(200, list.statusCode(), list.body());
            assertTrue(list.body().contains("\"echo\""), list.body());
            assertTrue(list.headers().firstValue("Mcp-Session-Id").isEmpty());

            final HttpResponse<String> call = post(client, "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\","
                    + "\"params\":{\"name\":\"echo\",\"arguments\":{\"text\":\"hi\"}}}");
            assertEquals(200, call.statusCode(), call.body());
            assertTrue(call.body().contains("echoed"), call.body());
        }
        flow.join(2000);
        service.deregisterTool("echo");
    }

    private HttpResponse<String> post(final HttpClient client, final String body) throws IOException, InterruptedException {
        final HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/mcp"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
