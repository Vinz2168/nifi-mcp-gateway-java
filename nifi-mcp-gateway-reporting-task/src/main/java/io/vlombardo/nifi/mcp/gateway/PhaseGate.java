package io.vlombardo.nifi.mcp.gateway;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Holds this gateway instance's current {@link NiFiPhase}. One instance is created per
 * {@code onScheduled} in {@link McpGatewayReportingTask}, seeded from the
 * {@code Initial NiFi Phase} property, and shared (global to this reporting task, not
 * per-session) by every tool registered in {@link McpToolRegistrar} and by the
 * {@code set_nifi_phase} tool that changes it at runtime.
 */
public final class PhaseGate {

    private final AtomicReference<NiFiPhase> current;

    public PhaseGate(final NiFiPhase initial) {
        this.current = new AtomicReference<>(initial);
    }

    public NiFiPhase get() {
        return current.get();
    }

    /** Sets the phase and returns the previous one. */
    public NiFiPhase set(final NiFiPhase phase) {
        return current.getAndSet(phase);
    }
}
