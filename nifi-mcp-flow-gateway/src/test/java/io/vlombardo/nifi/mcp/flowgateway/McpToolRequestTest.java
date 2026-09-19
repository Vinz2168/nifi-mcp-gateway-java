package io.vlombardo.nifi.mcp.flowgateway;

import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class McpToolRequestTest {

    /**
     * Hand-rolled fake rather than Mockito (not otherwise used in this project): the interface is
     * small enough that a real implementation backed by a simple queue is less to maintain than a
     * mocking framework's setup/verify boilerplate would be here.
     */
    static final class FakeMcpServerService extends AbstractControllerService implements McpServerService {

        final Deque<McpToolInvocation> toPoll = new ArrayDeque<>();
        final AtomicInteger registerCalls = new AtomicInteger();
        final AtomicInteger deregisterCalls = new AtomicInteger();
        String registeredToolName;
        String registeredOutputSchemaJson;

        @Override
        public void registerTool(final String toolName, final String description, final String inputSchemaJson,
                                  final String outputSchemaJson) {
            registeredToolName = toolName;
            registeredOutputSchemaJson = outputSchemaJson;
            registerCalls.incrementAndGet();
        }

        @Override
        public void deregisterTool(final String toolName) {
            deregisterCalls.incrementAndGet();
        }

        @Override
        public McpToolInvocation pollInvocation(final String toolName, final long maxWaitMillis) {
            return toPoll.poll();
        }

        @Override
        public String localNodeAddress() {
            return "test-node";
        }

        @Override
        public void completeInvocation(final String correlationId, final String originNode, final String responseJson,
                                        final boolean isError, final boolean structuredContent) {
            throw new UnsupportedOperationException("not exercised by McpToolRequest");
        }
    }

    private TestRunner runner;
    private FakeMcpServerService fakeService;

    @BeforeEach
    void setUp() throws InitializationException {
        runner = TestRunners.newTestRunner(McpToolRequest.class);
        fakeService = new FakeMcpServerService();
        runner.addControllerService("mcp-server-service", fakeService);
        runner.enableControllerService(fakeService);

        runner.setProperty(McpToolRequest.MCP_SERVER_SERVICE, "mcp-server-service");
        runner.setProperty(McpToolRequest.TOOL_NAME, "echo");
        runner.setProperty(McpToolRequest.TOOL_DESCRIPTION, "Echoes its input back");
        runner.setProperty(McpToolRequest.POLL_TIMEOUT_MILLIS, "10");
    }

    @Test
    void oneInvocationProducesExactlyOneFlowFileWithExpectedAttributesAndContent() {
        fakeService.toPoll.add(new McpToolInvocation("corr-1", "echo", Map.of("text", "hi")));

        runner.run();

        assertEquals(1, fakeService.registerCalls.get());
        assertEquals("echo", fakeService.registeredToolName);

        final List<MockFlowFile> flowFiles = runner.getFlowFilesForRelationship(McpToolRequest.SUCCESS);
        assertEquals(1, flowFiles.size());

        final MockFlowFile flowFile = flowFiles.get(0);
        flowFile.assertAttributeEquals(McpAttributes.CORRELATION_ID, "corr-1");
        flowFile.assertAttributeEquals(McpAttributes.TOOL_NAME, "echo");
        flowFile.assertAttributeEquals(McpAttributes.ORIGIN_NODE, "test-node");
        flowFile.assertContentEquals("{\"text\":\"hi\"}");

        assertEquals(1, fakeService.deregisterCalls.get());
    }

    @Test
    void outputSchemaPropertyIsForwardedToRegisterToolWhenSet() {
        runner.setProperty(McpToolRequest.OUTPUT_SCHEMA, "{\"type\":\"object\"}");

        runner.run();

        assertEquals("{\"type\":\"object\"}", fakeService.registeredOutputSchemaJson);
    }

    @Test
    void outputSchemaIsNullWhenLeftUnset() {
        runner.run();

        assertNull(fakeService.registeredOutputSchemaJson);
    }

    @Test
    void nullPollResultProducesNoFlowFile() {
        // toPoll left empty - pollInvocation() returns null, same as a normal tick with no MCP
        // client currently calling this tool.
        runner.run();

        assertTrue(runner.getFlowFilesForRelationship(McpToolRequest.SUCCESS).isEmpty());
    }
}
