package io.vlombardo.nifi.mcp.gateway;

import java.util.Locale;

/**
 * Operational phase gating which WRITE tools are currently callable (read-only tools are never
 * gated by phase - they're either exposed or not, per {@code Enable Write Operations}).
 *
 * <p>REVIEW allows no write tools at all; BUILD allows {@code create_*} tools; MODIFY allows
 * {@code update_*}/{@code delete_*} tools; OPERATE allows {@code start_*}/{@code stop_*}/
 * {@code enable_*}/{@code disable_*} and other runtime-action tools (bulk operations, replay,
 * counter reset); ALL (the default, matching pre-phase-system behavior) allows every write tool.
 *
 * <p>The current phase is held by a single {@link PhaseGate}, shared by every MCP client
 * connected to this gateway instance, changed at runtime via the {@code set_nifi_phase} tool.
 */
public enum NiFiPhase {
    REVIEW,
    BUILD,
    MODIFY,
    OPERATE,
    ALL;

    /** Parses a phase name case-insensitively, throwing a message safe to surface to an LLM caller. */
    public static NiFiPhase parse(final String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Phase must not be empty. Valid values: REVIEW, BUILD, MODIFY, OPERATE, ALL.");
        }
        try {
            return NiFiPhase.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unknown phase '" + value + "'. Valid values: REVIEW, BUILD, MODIFY, OPERATE, ALL.");
        }
    }
}
