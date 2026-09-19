package io.vlombardo.nifi.mcp.flowgateway;

import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.distributed.cache.client.Deserializer;
import org.apache.nifi.distributed.cache.client.DistributedMapCacheClient;
import org.apache.nifi.distributed.cache.client.Serializer;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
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
    void completeInvocationWithNoLocalPendingInvocationPublishesToTheClusterCache()
            throws InitializationException, McpToolRegistrationException {
        final FakeDistributedMapCacheClient cache = enableServiceWithClusterCacheClient();
        service.registerTool("echo", "Echoes its input back", "{\"type\":\"object\"}", null);

        // No enqueue() ever happened for this id - as if the FlowFile carrying the response
        // landed on this node while the original MCP call is still parked on a different one.
        service.completeInvocation("some-other-node-correlation-id", "{\"text\":\"hi\"}", false, false);

        assertTrue(cache.containsRawKey("mcp-result:some-other-node-correlation-id"),
                "completeInvocation should have published the result to the cluster cache "
                        + "since nothing was pending locally");
    }

    @Test
    void handleToolCallWithNoClusterCacheClientConfiguredNeverPollsOrPublishesAnywhereRemote()
            throws InitializationException, McpToolRegistrationException, InterruptedException {
        // clusterCacheClient == null on this service (default) - handleToolCall must take the
        // plain 3-arg awaitResult path, same as before cluster support existed.
        runner.enableControllerService(service);
        service.registerTool("echo", "Echoes its input back", "{\"type\":\"object\"}", null);

        final Thread caller = new Thread(() -> service.handleToolCall("echo", false, Map.of("text", "hi")));
        caller.start();
        final McpToolInvocation invocation = service.pollInvocation("echo", 1000);
        assertTrue(invocation != null, "handleToolCall should have enqueued an invocation for the caller to pick up");
        service.completeInvocation(invocation.correlationId(), "{\"text\":\"hi\"}", false, false);
        caller.join(2000);
        assertFalse(caller.isAlive(), "handleToolCall should have returned once completeInvocation resolved it locally");
    }

    @Test
    void pollRemoteResultReadsAndRemovesAResultFromTheClusterCache() throws InitializationException {
        final FakeDistributedMapCacheClient cache = enableServiceWithClusterCacheClient();
        cache.putRaw("mcp-result:remote-id", "{\"responseJson\":\"{\\\"text\\\":\\\"hi\\\"}\",\"isError\":false,\"structuredContent\":true}");

        final McpInvocationRegistry.InvocationResult result = service.pollRemoteResult("remote-id");

        assertTrue(result.structuredContent());
        assertFalse(result.isError());
        assertTrue(result.responseJson().contains("hi"));
        assertFalse(cache.containsRawKey("mcp-result:remote-id"), "a consumed remote result should be removed from the cache");
    }

    @Test
    void pollRemoteResultReturnsNullWhenNothingIsInTheClusterCacheYet() throws InitializationException {
        enableServiceWithClusterCacheClient();
        assertNull(service.pollRemoteResult("nobody-has-completed-this-yet"));
    }

    private FakeDistributedMapCacheClient enableServiceWithClusterCacheClient() throws InitializationException {
        final FakeDistributedMapCacheClient cache = new FakeDistributedMapCacheClient();
        runner.addControllerService("cluster-cache-client", cache);
        runner.enableControllerService(cache);
        runner.setProperty(service, StandardMcpServerService.CLUSTER_CACHE_CLIENT, "cluster-cache-client");
        runner.enableControllerService(service);
        return cache;
    }

    /**
     * In-memory {@link DistributedMapCacheClient} test double - only {@code put}/{@code get}/
     * {@code remove} are exercised by {@link StandardMcpServerService}, so the rest throw rather
     * than pretend to a behavior nothing here relies on. {@code containsRawKey}/{@code putRaw} are
     * test-only helpers, keyed on the same plain string a real {@code STRING_SERIALIZER} produces.
     */
    private static final class FakeDistributedMapCacheClient extends AbstractControllerService implements DistributedMapCacheClient {

        private final Map<String, byte[]> store = new ConcurrentHashMap<>();

        @Override
        public <K, V> boolean putIfAbsent(final K key, final V value, final Serializer<K> keySerializer,
                                           final Serializer<V> valueSerializer) {
            throw new UnsupportedOperationException("not used by StandardMcpServerService");
        }

        @Override
        public <K, V> V getAndPutIfAbsent(final K key, final V value, final Serializer<K> keySerializer,
                                           final Serializer<V> valueSerializer, final Deserializer<V> valueDeserializer) {
            throw new UnsupportedOperationException("not used by StandardMcpServerService");
        }

        @Override
        public <K> boolean containsKey(final K key, final Serializer<K> keySerializer) {
            throw new UnsupportedOperationException("not used by StandardMcpServerService");
        }

        @Override
        public <K, V> void put(final K key, final V value, final Serializer<K> keySerializer,
                                final Serializer<V> valueSerializer) throws IOException {
            store.put(serializeToString(key, keySerializer), serializeToBytes(value, valueSerializer));
        }

        @Override
        public <K, V> V get(final K key, final Serializer<K> keySerializer, final Deserializer<V> valueDeserializer)
                throws IOException {
            // Real MapCacheClientService always invokes the deserializer, with a zero-length
            // array (not null) on a miss - mirrored here so a Deserializer that only checks for
            // null on a miss (a real bug this test double once let through) fails this test the
            // same way it fails against the real service.
            final byte[] bytes = store.getOrDefault(serializeToString(key, keySerializer), new byte[0]);
            return valueDeserializer.deserialize(bytes);
        }

        @Override
        public void close() {
        }

        @Override
        public <K> boolean remove(final K key, final Serializer<K> keySerializer) throws IOException {
            return store.remove(serializeToString(key, keySerializer)) != null;
        }

        boolean containsRawKey(final String rawKey) {
            return store.containsKey(rawKey);
        }

        void putRaw(final String rawKey, final String rawValue) {
            store.put(rawKey, rawValue.getBytes(StandardCharsets.UTF_8));
        }

        private static <K> String serializeToString(final K key, final Serializer<K> keySerializer) throws IOException {
            final ByteArrayOutputStream out = new ByteArrayOutputStream();
            keySerializer.serialize(key, out);
            return out.toString(StandardCharsets.UTF_8);
        }

        private static <V> byte[] serializeToBytes(final V value, final Serializer<V> valueSerializer) throws IOException {
            final ByteArrayOutputStream out = new ByteArrayOutputStream();
            valueSerializer.serialize(value, out);
            return out.toByteArray();
        }
    }
}
