package io.vlombardo.nifi.mcp.gateway;

import java.io.IOException;

/**
 * Thrown by {@link NiFiApiClient} for non-2xx HTTP responses. Carries the status code so callers
 * can branch on it (e.g. {@code listClusterNodes()} treats 404/409 from {@code controller/cluster}
 * as "this NiFi isn't clustered" rather than an error) - mirrors {@code NiFiError.status_code} in
 * the Python client.py.
 */
public class NiFiApiException extends IOException {

    private final int statusCode;

    public NiFiApiException(final String message, final int statusCode) {
        super(message);
        this.statusCode = statusCode;
    }

    public int getStatusCode() {
        return statusCode;
    }
}
