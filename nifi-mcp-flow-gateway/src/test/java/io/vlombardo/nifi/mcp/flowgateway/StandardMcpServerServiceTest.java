package io.vlombardo.nifi.mcp.flowgateway;

import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Smoke test for the real (non-fake) implementation: exercises the actual Jetty + MCP server
 * bootstrap, not just the in-memory {@link McpInvocationRegistry} logic already covered by
 * {@link McpInvocationRegistryTest}.
 *
 * <p>Uses {@link McpToolRequest} only as a throwaway host processor for
 * {@link TestRunner#addControllerService} - it is never scheduled or triggered here.
 *
 * <p>The cross-node push path (an {@code Internal SSL Context Service} actually configured, a
 * second node's {@code InternalCompletionServlet} really receiving the push over mTLS) needs a
 * real certificate pair and is exercised by the live 2-node cluster test
 * ({@code test/cluster/}), not here - what's covered below is the decision logic
 * ({@link StandardMcpServerService#completeInvocation}'s local-first behavior, and that it
 * degrades to a no-op rather than throwing when no push capability is configured).
 */
class StandardMcpServerServiceTest {

    private TestRunner runner;
    private StandardMcpServerService service;

    @BeforeEach
    void setUp() throws InitializationException, IOException {
        runner = TestRunners.newTestRunner(McpToolRequest.class);
        service = new StandardMcpServerService();
        runner.addControllerService("mcp-server-service", service);

        // Bind address/timeout are left at their defaults; only the port is overridden to an
        // ephemeral one so this test never flakes on "address already in use" against whatever
        // is running on the project's documented default (8979) on the machine running it.
        final int freePort;
        try (ServerSocket probe = new ServerSocket(0)) {
            freePort = probe.getLocalPort();
        }
        runner.setProperty(service, StandardMcpServerService.MCP_HTTP_PORT, String.valueOf(freePort));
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
    void localNodeAddressReflectsTheConfiguredValue() {
        runner.setProperty(service, StandardMcpServerService.THIS_NODE_ADDRESS, "nifi-node1");
        runner.enableControllerService(service);

        assertEquals("nifi-node1", service.localNodeAddress());
    }

    @Test
    void completeInvocationOnALocallyPendingInvocationCompletesItRegardlessOfOriginNode()
            throws McpToolRegistrationException, InterruptedException {
        // No Internal SSL Context Service configured - this only exercises the local-first path.
        runner.enableControllerService(service);
        service.registerTool("echo", "Echoes its input back", "{\"type\":\"object\"}", null);

        final Thread caller = new Thread(() -> service.handleToolCall("echo", false, Map.of("text", "hi")));
        caller.start();
        final McpToolInvocation invocation = service.pollInvocation("echo", 1000);
        assertTrue(invocation != null, "handleToolCall should have enqueued an invocation for the caller to pick up");

        // "some-other-node" would be wrong if this were actually consulted - proves the local
        // registry lookup wins before any address comparison would even matter.
        service.completeInvocation(invocation.correlationId(), "some-other-node", "{\"text\":\"hi\"}", false, false);
        caller.join(2000);

        assertFalse(caller.isAlive(), "handleToolCall should have returned once completeInvocation resolved it locally");
    }

    @Test
    void completeInvocationWithNoLocalPendingInvocationAndNoPushCapabilityConfiguredIsAHarmlessNoOp() {
        // Default config: no Internal SSL Context Service, so there is no way to push anywhere -
        // completeInvocation must not throw just because nothing was pending locally.
        runner.enableControllerService(service);

        assertDoesNotThrow(() -> service.completeInvocation(
                "no-such-correlation-id", "some-other-node", "{\"text\":\"hi\"}", false, false));
    }
}
