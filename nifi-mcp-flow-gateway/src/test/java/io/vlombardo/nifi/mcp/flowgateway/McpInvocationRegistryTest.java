package io.vlombardo.nifi.mcp.flowgateway;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class McpInvocationRegistryTest {

    private final McpInvocationRegistry registry = new McpInvocationRegistry();

    @Test
    void happyPathEnqueuePollCompleteAwaitResult() throws Exception {
        registry.registerToolQueue("echo");

        final McpInvocationRegistry.Enqueued enqueued = registry.enqueue("echo", Map.of("text", "hi"));
        assertNotNull(enqueued.correlationId());

        final McpToolInvocation invocation = registry.poll("echo", 1000);
        assertNotNull(invocation);
        assertEquals(enqueued.correlationId(), invocation.correlationId());
        assertEquals("echo", invocation.toolName());
        assertEquals(Map.of("text", "hi"), invocation.arguments());

        registry.complete(invocation.correlationId(), "{\"text\":\"hi\"}", false, false);

        final McpInvocationRegistry.InvocationResult result =
                registry.awaitResult(enqueued.correlationId(), enqueued.future(), 1000);
        assertEquals("{\"text\":\"hi\"}", result.responseJson());
        assertFalse(result.isError());
        assertFalse(result.structuredContent());
    }

    @Test
    void awaitResultTimesOutWhenNobodyCompletesTheInvocation() throws Exception {
        registry.registerToolQueue("echo");
        final McpInvocationRegistry.Enqueued enqueued = registry.enqueue("echo", Map.of());

        // Nothing ever polls/completes this invocation - awaitResult must give up on its own
        // timeout rather than block forever.
        assertThrows(TimeoutException.class,
                () -> registry.awaitResult(enqueued.correlationId(), enqueued.future(), 200));
    }

    @Test
    void deregisterToolQueueFailsStillQueuedInvocationsInsteadOfLeavingThemHanging() throws Exception {
        registry.registerToolQueue("echo");
        final McpInvocationRegistry.Enqueued enqueued = registry.enqueue("echo", Map.of());

        // Never polled - still sitting in the queue when the tool is deregistered.
        registry.deregisterToolQueue("echo");

        // deregisterToolQueue fails the invocation by completing (not exceptionally failing) its
        // future with an error result - awaitResult/get() must return normally here, not throw.
        final McpInvocationRegistry.InvocationResult result = enqueued.future().get();
        assertTrue(result.isError());
        assertTrue(result.responseJson().contains("deregistered"));

        // The queue is gone: a subsequent poll for the same tool name returns null rather than
        // throwing, mirroring the "no such tool" contract poll() has for a name that never
        // existed.
        assertNull(registry.poll("echo", 50));
    }

    @Test
    void registerToolQueueThrowsWhenTheToolIsAlreadyRegistered() {
        registry.registerToolQueue("echo");
        assertThrows(IllegalStateException.class, () -> registry.registerToolQueue("echo"));
    }

    @Test
    void enqueueOnAnUnregisteredToolReturnsAnAlreadyFailedFuture() {
        final McpInvocationRegistry.Enqueued enqueued = registry.enqueue("no-such-tool", Map.of());
        assertNull(enqueued.correlationId());
        assertTrue(enqueued.future().isDone());
        assertThrows(ExecutionException.class, () -> enqueued.future().get());
    }

    @Test
    void completeReturnsTrueWhenAnInvocationWasPendingLocallyAndFalseOtherwise() throws Exception {
        registry.registerToolQueue("echo");
        final McpInvocationRegistry.Enqueued enqueued = registry.enqueue("echo", Map.of());

        assertTrue(registry.complete(enqueued.correlationId(), "{}", false, false));
        // awaitResult removes the pendingResults entry once it picks up the result (see its own
        // Javadoc) - only after that does the same id stop being "pending locally".
        registry.awaitResult(enqueued.correlationId(), enqueued.future(), 1000);
        assertFalse(registry.complete(enqueued.correlationId(), "{}", false, false));
        // An id that was never issued by this registry at all - e.g. it belongs to an invocation
        // that started on a different cluster node.
        assertFalse(registry.complete("no-such-correlation-id", "{}", false, false));
    }

    @Test
    void awaitResultWithFallbackReturnsTheRemoteResultWhenTheLocalFutureNeverCompletes() throws Exception {
        registry.registerToolQueue("echo");
        final McpInvocationRegistry.Enqueued enqueued = registry.enqueue("echo", Map.of());

        final McpInvocationRegistry.InvocationResult remoteResult =
                new McpInvocationRegistry.InvocationResult("{\"from\":\"another-node\"}", false, false);

        final McpInvocationRegistry.InvocationResult result = registry.awaitResult(
                enqueued.correlationId(), enqueued.future(), 2000, () -> remoteResult, 50);
        assertEquals(remoteResult, result);
    }

    @Test
    void awaitResultWithFallbackStillTimesOutAtTheFullTimeoutWhenTheFallbackNeverProducesAResult() {
        registry.registerToolQueue("echo");
        final McpInvocationRegistry.Enqueued enqueued = registry.enqueue("echo", Map.of());

        final long start = System.currentTimeMillis();
        assertThrows(TimeoutException.class, () -> registry.awaitResult(
                enqueued.correlationId(), enqueued.future(), 300, () -> null, 50));
        final long elapsed = System.currentTimeMillis() - start;

        // Bounded by the overall timeout (300ms), not by one poll slice (50ms) - a generous upper
        // bound keeps this from flaking on a slow CI box while still catching "only waited one
        // slice" regressions (which would come in well under 300ms).
        assertTrue(elapsed >= 300, "expected to wait out the full timeout, only waited " + elapsed + "ms");
        assertTrue(elapsed < 1500, "expected to stop close to the timeout, actually waited " + elapsed + "ms");
    }

    @Test
    void awaitResultWithFallbackPrefersALocalCompletionOverTheFallback() throws Exception {
        registry.registerToolQueue("echo");
        final McpInvocationRegistry.Enqueued enqueued = registry.enqueue("echo", Map.of());
        registry.complete(enqueued.correlationId(), "{\"from\":\"local\"}", false, false);

        final AtomicInteger fallbackCalls = new AtomicInteger();
        final McpInvocationRegistry.InvocationResult result = registry.awaitResult(
                enqueued.correlationId(), enqueued.future(), 2000,
                () -> {
                    fallbackCalls.incrementAndGet();
                    return new McpInvocationRegistry.InvocationResult("{\"from\":\"remote\"}", false, false);
                }, 50);

        assertEquals("{\"from\":\"local\"}", result.responseJson());
        assertEquals(0, fallbackCalls.get(), "fallback should never be consulted once the local future is already done");
    }
}
