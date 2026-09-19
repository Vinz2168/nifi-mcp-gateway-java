package io.vlombardo.nifi.mcp.flowgateway;

import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class McpToolResponseTest {

    /** Hand-rolled fake, same rationale as {@link McpToolRequestTest.FakeMcpServerService}. */
    static final class FakeMcpServerService extends AbstractControllerService implements McpServerService {

        final AtomicInteger completeCalls = new AtomicInteger();
        String lastCorrelationId;
        String lastOriginNode;
        String lastResponseJson;
        boolean lastIsError;
        boolean lastStructuredContent;

        @Override
        public void registerTool(final String toolName, final String description, final String inputSchemaJson,
                                  final String outputSchemaJson) {
            throw new UnsupportedOperationException("not exercised by McpToolResponse");
        }

        @Override
        public void deregisterTool(final String toolName) {
            throw new UnsupportedOperationException("not exercised by McpToolResponse");
        }

        @Override
        public McpToolInvocation pollInvocation(final String toolName, final long maxWaitMillis) {
            throw new UnsupportedOperationException("not exercised by McpToolResponse");
        }

        @Override
        public String localNodeAddress() {
            throw new UnsupportedOperationException("not exercised by McpToolResponse");
        }

        @Override
        public void completeInvocation(final String correlationId, final String originNode, final String responseJson,
                                        final boolean isError, final boolean structuredContent) {
            completeCalls.incrementAndGet();
            lastCorrelationId = correlationId;
            lastOriginNode = originNode;
            lastResponseJson = responseJson;
            lastIsError = isError;
            lastStructuredContent = structuredContent;
        }
    }

    private TestRunner runner;
    private FakeMcpServerService fakeService;

    @BeforeEach
    void setUp() throws InitializationException {
        runner = TestRunners.newTestRunner(McpToolResponse.class);
        fakeService = new FakeMcpServerService();
        runner.addControllerService("mcp-server-service", fakeService);
        runner.enableControllerService(fakeService);

        runner.setProperty(McpToolResponse.MCP_SERVER_SERVICE, "mcp-server-service");
    }

    @Test
    void completesTheInvocationWithTheFlowFilesCorrelationIdAndContent() {
        runner.enqueue("{\"result\":\"hi\"}", Map.of(McpAttributes.CORRELATION_ID, "corr-1"));

        runner.run();

        assertEquals(1, fakeService.completeCalls.get());
        assertEquals("corr-1", fakeService.lastCorrelationId);
        assertEquals("{\"result\":\"hi\"}", fakeService.lastResponseJson);
        assertFalse(fakeService.lastIsError);
        assertFalse(fakeService.lastStructuredContent);

        final List<MockFlowFile> flowFiles = runner.getFlowFilesForRelationship(McpToolResponse.SUCCESS);
        assertEquals(1, flowFiles.size());
    }

    @Test
    void structuredContentPropertyIsForwardedToCompleteInvocation() {
        runner.setProperty(McpToolResponse.STRUCTURED_CONTENT, "true");
        runner.enqueue("{\"result\":\"hi\"}", Map.of(McpAttributes.CORRELATION_ID, "corr-3"));

        runner.run();

        assertTrue(fakeService.lastStructuredContent);
    }

    @Test
    void originNodeAttributeIsForwardedToCompleteInvocation() {
        runner.enqueue("{\"result\":\"hi\"}", Map.of(
                McpAttributes.CORRELATION_ID, "corr-4",
                McpAttributes.ORIGIN_NODE, "nifi-node1"));

        runner.run();

        assertEquals("nifi-node1", fakeService.lastOriginNode);
    }

    @Test
    void isErrorAttributeIsForwardedWhenPresent() {
        runner.enqueue("{\"error\":\"boom\"}", Map.of(
                McpAttributes.CORRELATION_ID, "corr-2",
                "mcp.is.error", "true"));

        runner.run();

        assertEquals(1, fakeService.completeCalls.get());
        assertTrue(fakeService.lastIsError);
    }

    @Test
    void missingCorrelationIdAttributeRoutesToFailureWithoutCompletingAnyInvocation() {
        runner.enqueue("{\"result\":\"hi\"}", Map.of());

        runner.run();

        assertEquals(0, fakeService.completeCalls.get());
        runner.assertAllFlowFilesTransferred(McpToolResponse.FAILURE, 1);
    }
}
