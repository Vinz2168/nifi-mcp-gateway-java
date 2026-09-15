package io.vlombardo.nifi.mcp.flowgateway;

import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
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
}
