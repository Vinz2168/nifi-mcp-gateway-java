package io.vlombardo.nifi.mcp.gateway;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.json.jackson3.JacksonMcpJsonMapper;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.server.transport.HttpServletStreamableServerTransportProvider;
import io.modelcontextprotocol.spec.McpSchema.ServerCapabilities;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.annotation.lifecycle.OnStopped;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.ValidationContext;
import org.apache.nifi.components.ValidationResult;
import org.apache.nifi.controller.ConfigurationContext;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.reporting.AbstractReportingTask;
import org.apache.nifi.reporting.ReportingContext;
import org.apache.nifi.ssl.SSLContextProvider;
import org.eclipse.jetty.ee11.servlet.ServletContextHandler;
import org.eclipse.jetty.ee11.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;

import javax.net.ssl.SSLContext;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;

/**
 * Embeds a Model Context Protocol server inside NiFi. On {@link OnScheduled} it builds an
 * mTLS-authenticated REST client pointed at this NiFi instance's own API, registers the read-only
 * inspection tools (and, if {@link #ENABLE_WRITE_OPERATIONS} is true, the write/management tools
 * too - full parity with the standalone Python MCP server's tool set) on an MCP server, and
 * serves it over Streamable HTTP via an embedded Jetty instance. {@link OnStopped} tears both
 * down.
 *
 * <p>This component does nothing on its own {@code onTrigger} tick: all the work happens once,
 * at start, and then the Jetty server runs independently in its own thread(s) until stopped.
 * The scheduling period configured in the NiFi UI is therefore irrelevant to functionality -
 * set it to whatever the minimum allowed value is.
 *
 * <p>Authorization model: this task never touches NiFi's internal flow objects directly. Every
 * tool call is a plain HTTPS request to {@code https://<host>/nifi-api/...}, authenticated with
 * the client certificate supplied by the configured {@link SSLContextProvider}. Whatever NiFi
 * access policies that certificate's identity (its DN) has are exactly what these tools can do -
 * nothing more. Grant that identity read-only policies (view the flow, view components) unless
 * you intend to add write tools later, in which case grant only what those tools need.
 */
@Tags({"mcp", "model context protocol", "ai", "agent", "gateway"})
@CapabilityDescription("Runs an embedded Model Context Protocol (MCP) server that exposes NiFi flow "
        + "inspection (and, optionally, flow management) as MCP tools over Streamable HTTP, "
        + "authenticating back to this NiFi instance's own REST API via mTLS using the configured "
        + "SSL Context Service.")
public class McpGatewayReportingTask extends AbstractReportingTask {

    public static final PropertyDescriptor NIFI_API_BASE_URL = new PropertyDescriptor.Builder()
            .name("nifi-api-base-url")
            .displayName("NiFi API Base URL")
            .description("Base URL of this NiFi instance's own REST API, e.g. https://localhost:8443/nifi-api. "
                    + "Loopback is recommended since this task always calls the node it runs on.")
            .required(true)
            .defaultValue("https://localhost:8443/nifi-api")
            .addValidator(StandardValidators.URL_VALIDATOR)
            .build();

    public static final PropertyDescriptor SSL_CONTEXT_SERVICE = new PropertyDescriptor.Builder()
            .name("ssl-context-service")
            .displayName("SSL Context Service")
            .description("Supplies the client certificate used to authenticate (mTLS) against this NiFi "
                    + "instance's own REST API, and the truststore used to trust its server certificate. "
                    + "The certificate's DN must be granted NiFi access policies for whatever this task's "
                    + "tools need to read (or write, if you add write tools later). "
                    + "Required when the NiFi API Base URL is https://; may be left unset for an "
                    + "unsecured http:// NiFi (e.g. a local development instance).")
            .required(false)
            .identifiesControllerService(SSLContextProvider.class)
            .build();

    public static final PropertyDescriptor MCP_BIND_ADDRESS = new PropertyDescriptor.Builder()
            .name("mcp-bind-address")
            .displayName("MCP Server Bind Address")
            .description("Network interface the embedded MCP server binds to. Use 127.0.0.1 to restrict "
                    + "access to processes on the same host.")
            .required(true)
            .defaultValue("127.0.0.1")
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final PropertyDescriptor MCP_HTTP_PORT = new PropertyDescriptor.Builder()
            .name("mcp-http-port")
            .displayName("MCP Server Port")
            .description("TCP port the embedded MCP server listens on.")
            .required(true)
            .defaultValue("8977")
            .addValidator(StandardValidators.PORT_VALIDATOR)
            .build();

    public static final PropertyDescriptor ENABLE_WRITE_OPERATIONS = new PropertyDescriptor.Builder()
            .name("enable-write-operations")
            .displayName("Enable Write Operations")
            .description("If false (default), only read-only inspection tools are exposed - safe for exploration. "
                    + "If true, write tools that create/update/delete/start/stop NiFi components are also exposed. "
                    + "Mirrors the NIFI_READONLY switch in the standalone Python MCP server. Combine with narrowly "
                    + "scoped NiFi access policies on the mTLS client certificate's identity rather than relying on "
                    + "this flag alone.")
            .required(true)
            .defaultValue("false")
            .allowableValues("true", "false")
            .build();

    public static final PropertyDescriptor INITIAL_NIFI_PHASE = new PropertyDescriptor.Builder()
            .name("initial-nifi-phase")
            .displayName("Initial NiFi Phase")
            .description("Starting value of the operational phase gate (see the set_nifi_phase tool), which "
                    + "restricts which WRITE tools are callable at any given moment - read-only tools are never "
                    + "affected. REVIEW allows no write tools; BUILD allows create_* tools; MODIFY allows "
                    + "update_*/delete_* tools; OPERATE allows start_*/stop_*/enable_*/disable_* and other "
                    + "runtime-action tools; ALL (default) allows every write tool, matching this gateway's "
                    + "behavior before the phase system existed. Only matters when Enable Write Operations is "
                    + "true. An MCP client can change this at runtime via set_nifi_phase without restarting this "
                    + "task - this property only sets where each (re)start begins. The phase is shared by every "
                    + "client connected to this gateway, not per-session.")
            .required(true)
            .defaultValue("All")
            .allowableValues("Review", "Build", "Modify", "Operate", "All")
            .build();

    public static final PropertyDescriptor INITIAL_DRY_RUN = new PropertyDescriptor.Builder()
            .name("initial-dry-run")
            .displayName("Initial Dry Run")
            .description("Starting value of the dry-run flag (see the set_dry_run tool). While on, every "
                    + "WRITE/CONTROL tool describes what it would do instead of calling the NiFi REST API - "
                    + "read-only tools are never affected. Only matters when Enable Write Operations is true. "
                    + "An MCP client can change this at runtime via set_dry_run without restarting this task - "
                    + "this property only sets where each (re)start begins. Shared by every client connected to "
                    + "this gateway, not per-session.")
            .required(true)
            .defaultValue("false")
            .allowableValues("true", "false")
            .build();

    public static final PropertyDescriptor ENABLE_AUDIT_LOG = new PropertyDescriptor.Builder()
            .name("enable-audit-log")
            .displayName("Enable Audit Log")
            .description("If true (default), every MCP tool call is written as a structured JSON line to this "
                    + "reporting task's own NiFi log at INFO level - timestamp, tool name, arguments (with "
                    + "password/token/credential/key/auth-like values redacted), and outcome (ok/dry_run/error). "
                    + "Set to false to disable.")
            .required(true)
            .defaultValue("true")
            .allowableValues("true", "false")
            .build();

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS =
            List.of(NIFI_API_BASE_URL, SSL_CONTEXT_SERVICE, MCP_BIND_ADDRESS, MCP_HTTP_PORT, ENABLE_WRITE_OPERATIONS,
                    INITIAL_NIFI_PHASE, INITIAL_DRY_RUN, ENABLE_AUDIT_LOG);

    private volatile Server jettyServer;
    private volatile McpSyncServer mcpServer;

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @Override
    protected Collection<ValidationResult> customValidate(final ValidationContext context) {
        final List<ValidationResult> results = new ArrayList<>();
        final String url = context.getProperty(NIFI_API_BASE_URL).getValue();
        if (isHttps(url) && !context.getProperty(SSL_CONTEXT_SERVICE).isSet()) {
            results.add(new ValidationResult.Builder()
                    .subject(SSL_CONTEXT_SERVICE.getDisplayName())
                    .valid(false)
                    .explanation("an SSL Context Service is required when the NiFi API Base URL uses https://")
                    .build());
        }
        return results;
    }

    static boolean isHttps(final String url) {
        return url != null && url.trim().toLowerCase(Locale.ROOT).startsWith("https://");
    }

    @OnScheduled
    public void onScheduled(final ConfigurationContext context) throws Exception {
        final String apiBaseUrl = context.getProperty(NIFI_API_BASE_URL).getValue();
        final String bindAddress = context.getProperty(MCP_BIND_ADDRESS).getValue();
        final int port = context.getProperty(MCP_HTTP_PORT).asInteger();

        // Plain http:// (unsecured NiFi): no SSL Context Service, no client certificate.
        final SSLContextProvider sslContextProvider = context.getProperty(SSL_CONTEXT_SERVICE).isSet()
                ? context.getProperty(SSL_CONTEXT_SERVICE).asControllerService(SSLContextProvider.class)
                : null;
        final SSLContext sslContext = sslContextProvider == null ? null : sslContextProvider.createContext();

        // Jackson 2 mapper: only for our own NiFi REST JSON parsing (NiFiApiClient), unrelated
        // to the MCP SDK's own JSON handling below.
        final ObjectMapper jacksonMapper = new ObjectMapper();
        final NiFiApiClient apiClient = new NiFiApiClient(apiBaseUrl, sslContext, jacksonMapper);

        // The MCP SDK (mcp-core 2.0.1) requires its own McpJsonMapper, backed by Jackson 3
        // (tools.jackson.*, a different artifact from the Jackson 2 used above) - there is no
        // built-in default, it must be constructed explicitly.
        final McpJsonMapper mcpJsonMapper = new JacksonMcpJsonMapper(tools.jackson.databind.json.JsonMapper.builder().build());

        final HttpServletStreamableServerTransportProvider transportProvider =
                HttpServletStreamableServerTransportProvider.builder()
                        .mcpEndpoint("/mcp")
                        .jsonMapper(mcpJsonMapper)
                        .build();

        // Tool capabilities must be declared explicitly, or addTool() below throws
        // IllegalStateException("Server must be configured with tool capabilities").
        mcpServer = McpServer.sync(transportProvider)
                .serverInfo("nifi-mcp-gateway", "0.1.0")
                .instructions(McpInstructions.get())
                .jsonMapper(mcpJsonMapper)
                .capabilities(ServerCapabilities.builder().tools(true).build())
                .build();

        final boolean enableWriteOperations = context.getProperty(ENABLE_WRITE_OPERATIONS).asBoolean();
        final NiFiPhase initialPhase = NiFiPhase.parse(context.getProperty(INITIAL_NIFI_PHASE).getValue());
        final PhaseGate phaseGate = new PhaseGate(initialPhase);
        final boolean initialDryRun = context.getProperty(INITIAL_DRY_RUN).asBoolean();
        final DryRunGate dryRunGate = new DryRunGate(initialDryRun);
        final boolean auditEnabled = context.getProperty(ENABLE_AUDIT_LOG).asBoolean();
        final AuditLog auditLog = new AuditLog(getLogger(), jacksonMapper, auditEnabled);
        McpToolRegistrar.registerTools(mcpServer, apiClient, mcpJsonMapper, jacksonMapper, enableWriteOperations,
                phaseGate, dryRunGate, auditLog);

        // HttpServletStreamableServerTransportProvider extends HttpServlet directly, so it can
        // be registered like any other servlet.
        final ServletContextHandler handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
        handler.setContextPath("/");
        handler.addServlet(new ServletHolder(transportProvider), "/mcp/*");

        jettyServer = new Server();
        final ServerConnector connector = new ServerConnector(jettyServer);
        connector.setHost(bindAddress);
        connector.setPort(port);
        jettyServer.addConnector(connector);
        jettyServer.setHandler(handler);
        jettyServer.start();

        getLogger().info("NiFi MCP Gateway listening on {}:{}/mcp, proxying to {} (write operations {}, initial "
                        + "phase {}, initial dry run {}, audit log {})",
                new Object[]{bindAddress, port, apiBaseUrl, enableWriteOperations ? "ENABLED" : "disabled",
                        initialPhase, initialDryRun, auditEnabled ? "enabled" : "disabled"});
    }

    @OnStopped
    public void onStopped() throws Exception {
        if (mcpServer != null) {
            mcpServer.close();
            mcpServer = null;
        }
        if (jettyServer != null) {
            jettyServer.stop();
            jettyServer = null;
        }
    }

    @Override
    public void onTrigger(final ReportingContext context) {
        // Intentionally empty: all work is done once in onScheduled/onStopped. The embedded
        // Jetty + MCP server runs continuously on its own thread(s) regardless of this task's
        // configured run schedule.
    }
}
