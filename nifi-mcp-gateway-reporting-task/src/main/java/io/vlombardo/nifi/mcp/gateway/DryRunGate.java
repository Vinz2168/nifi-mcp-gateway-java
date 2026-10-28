package io.vlombardo.nifi.mcp.gateway;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Holds this gateway instance's current dry-run flag. One instance is created per
 * {@code onScheduled} in {@link McpGatewayReportingTask}, seeded from the {@code Initial Dry Run}
 * property, and shared (global to this reporting task, not per-session) by every phase-gated
 * write/control tool in {@link McpToolRegistrar} and by the {@code set_dry_run} tool that changes
 * it at runtime. While on, those tools describe what they would do instead of calling the NiFi
 * REST API; read-only tools are never affected.
 */
public final class DryRunGate {

    private final AtomicBoolean current;

    public DryRunGate(final boolean initial) {
        this.current = new AtomicBoolean(initial);
    }

    public boolean get() {
        return current.get();
    }

    /** Sets the flag and returns the previous value. */
    public boolean set(final boolean dryRun) {
        return current.getAndSet(dryRun);
    }
}
