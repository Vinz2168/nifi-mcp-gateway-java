package io.vlombardo.nifi.mcp.flowgateway;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Tracks pending MCP tool invocations between the MCP call handler thread (which blocks on
 * {@link #awaitResult}) and the NiFi processor threads that dequeue work ({@link #poll}) and
 * signal completion ({@link #complete}).
 *
 * <p>Deliberately isolated from any Jetty/MCP-SDK/NiFi-controller-service concern: this class
 * knows nothing about HTTP, {@code McpSyncServer}, or {@code ControllerService} lifecycle - it is
 * pure in-memory bookkeeping, local to one JVM. Cross-node completion (see
 * {@link StandardMcpServerService}'s cluster mode) works by getting a result pushed into *this
 * same* {@link #complete} method on whichever node is actually waiting - this class itself stays
 * unaware that a completion might have originated on a different node.
 */
final class McpInvocationRegistry {

    /** One entry per registered tool name, created by registerTool / removed by deregisterTool. */
    private final Map<String, BlockingQueue<McpToolInvocation>> queuesByTool = new ConcurrentHashMap<>();

    /** One entry per in-flight invocation, from enqueue until complete() or timeout in awaitResult. */
    private final Map<String, CompletableFuture<InvocationResult>> pendingResults = new ConcurrentHashMap<>();

    /** Result of one invocation, handed back from complete() to whichever call is blocked in awaitResult(). */
    record InvocationResult(String responseJson, boolean isError, boolean structuredContent) {
    }

    /** Pairing returned by enqueue(): the correlation id awaitResult() needs, plus its future. */
    record Enqueued(String correlationId, CompletableFuture<InvocationResult> future) {
    }

    void registerToolQueue(final String toolName) {
        if (queuesByTool.putIfAbsent(toolName, new LinkedBlockingQueue<>()) != null) {
            throw new IllegalStateException("Tool '" + toolName + "' is already registered");
        }
    }

    /** Fails any invocation still queued or awaiting a result for this tool, then drops the queue. */
    void deregisterToolQueue(final String toolName) {
        final BlockingQueue<McpToolInvocation> queue = queuesByTool.remove(toolName);
        if (queue == null) {
            return;
        }
        McpToolInvocation leftover;
        while ((leftover = queue.poll()) != null) {
            complete(leftover.correlationId(), "{\"error\":\"Tool deregistered before it was handled\"}", true, false);
        }
    }

    /**
     * Enqueues a new invocation for {@code toolName} and returns its correlation id together with
     * a future that completes once {@link #complete} is called with that same id, or fails on
     * timeout when awaited via {@link #awaitResult}.
     */
    Enqueued enqueue(final String toolName, final Map<String, Object> arguments) {
        final BlockingQueue<McpToolInvocation> queue = queuesByTool.get(toolName);
        if (queue == null) {
            final CompletableFuture<InvocationResult> failed =
                    CompletableFuture.failedFuture(new IllegalStateException("No such tool registered: " + toolName));
            return new Enqueued(null, failed);
        }
        final String correlationId = UUID.randomUUID().toString();
        final CompletableFuture<InvocationResult> future = new CompletableFuture<>();
        pendingResults.put(correlationId, future);
        queue.add(new McpToolInvocation(correlationId, toolName, arguments));
        return new Enqueued(correlationId, future);
    }

    /** Blocks up to maxWaitMillis for the next invocation of a tool; null on timeout (not an error). */
    McpToolInvocation poll(final String toolName, final long maxWaitMillis) throws InterruptedException {
        final BlockingQueue<McpToolInvocation> queue = queuesByTool.get(toolName);
        if (queue == null) {
            return null;
        }
        return queue.poll(maxWaitMillis, TimeUnit.MILLISECONDS);
    }

    /**
     * Waits up to {@code timeoutMillis} for {@code future} (from {@link #enqueue}) to complete.
     * Removes the pending entry regardless of outcome, so a late {@link #complete} call after a
     * timeout is a harmless no-op rather than a leak.
     */
    InvocationResult awaitResult(final String correlationId, final CompletableFuture<InvocationResult> future, final long timeoutMillis)
            throws InterruptedException, TimeoutException {
        try {
            return future.get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (final java.util.concurrent.ExecutionException e) {
            throw new IllegalStateException("Invocation " + correlationId + " failed unexpectedly", e.getCause());
        } finally {
            pendingResults.remove(correlationId);
        }
    }

    /**
     * Completes a pending invocation. Unknown/already-resolved correlation ids are a normal race
     * (the MCP caller may already have timed out) and must not throw.
     *
     * @return {@code true} if a pending invocation was found (and completed) locally, {@code
     * false} if this correlation id has no pending future in this registry - e.g. it belongs to an
     * invocation that started on a different cluster node, for a caller that wants to fall back to
     * some cross-node mechanism in that case.
     */
    boolean complete(final String correlationId, final String responseJson, final boolean isError, final boolean structuredContent) {
        final CompletableFuture<InvocationResult> future = pendingResults.get(correlationId);
        if (future != null) {
            future.complete(new InvocationResult(responseJson, isError, structuredContent));
            return true;
        }
        return false;
    }
}
