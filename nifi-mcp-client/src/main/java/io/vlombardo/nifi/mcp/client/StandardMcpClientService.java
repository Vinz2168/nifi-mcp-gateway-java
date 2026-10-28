package io.vlombardo.nifi.mcp.client;

import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.client.transport.HttpClientSseClientTransport;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.client.transport.ServerParameters;
import io.modelcontextprotocol.client.transport.StdioClientTransport;
import io.modelcontextprotocol.client.transport.customizer.McpSyncHttpClientRequestCustomizer;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.json.TypeRef;
import io.modelcontextprotocol.json.jackson3.JacksonMcpJsonMapper;
import io.modelcontextprotocol.spec.McpClientTransport;
import io.modelcontextprotocol.spec.McpError;
import io.modelcontextprotocol.spec.McpSchema;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.GetPromptRequest;
import io.modelcontextprotocol.spec.McpSchema.GetPromptResult;
import io.modelcontextprotocol.spec.McpSchema.ListPromptsResult;
import io.modelcontextprotocol.spec.McpSchema.ListResourcesResult;
import io.modelcontextprotocol.spec.McpSchema.ListToolsResult;
import io.modelcontextprotocol.spec.McpSchema.ReadResourceRequest;
import io.modelcontextprotocol.spec.McpSchema.ReadResourceResult;
import org.apache.nifi.annotation.behavior.Restricted;
import org.apache.nifi.annotation.behavior.Restriction;
import org.apache.nifi.annotation.behavior.SupportsSensitiveDynamicProperties;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnDisabled;
import org.apache.nifi.annotation.lifecycle.OnEnabled;
import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.components.ConfigVerificationResult.Outcome;
import org.apache.nifi.components.DescribedValue;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.RequiredPermission;
import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.controller.ConfigurationContext;
import org.apache.nifi.controller.VerifiableControllerService;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.migration.PropertyConfiguration;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.ssl.SSLContextProvider;

import javax.net.ssl.SSLContext;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Holds one MCP client session towards a remote MCP server and shares it across every
 * {@link InvokeMcpServer} referencing this service - the client-side mirror of the flow gateway's
 * {@code StandardMcpServerService}.
 *
 * <p>The session is opened eagerly in {@code onEnabled} but failures there are only logged: a
 * remote server that is briefly down must not leave the service stuck in ENABLING and every
 * referencing processor invalid. Instead each call goes through {@link #client()}, which
 * (re)connects lazily. Any failure that is not a JSON-RPC error answered by the server
 * ({@link McpError}) drops the session, so a restarted server - which no longer knows our
 * {@code Mcp-Session-Id} - is picked up on the next call rather than failing forever. Calls are
 * never retried automatically: a {@code tools/call} is not guaranteed idempotent, so whether to
 * retry is a flow decision (the processor's {@code failure} relationship), not this service's.
 *
 * <p>Restricted because the STDIO transport launches an arbitrary local command as the NiFi user.
 */
@Tags({"mcp", "model context protocol", "ai", "agent", "client"})
@CapabilityDescription("Maintains an MCP (Model Context Protocol) client session towards a remote MCP server "
        + "over Streamable HTTP, legacy HTTP+SSE, or a local STDIO process, and shares it with processors such "
        + "as InvokeMcpServer. Dynamic properties are sent as HTTP headers on every request (HTTP transports only).")
@SupportsSensitiveDynamicProperties
@Restricted(restrictions = {
        @Restriction(requiredPermission = RequiredPermission.EXECUTE_CODE,
                explanation = "With the STDIO transport, the configured command is executed on the NiFi host "
                        + "with the privileges of the NiFi process.")
})
public class StandardMcpClientService extends AbstractControllerService
        implements McpClientService, VerifiableControllerService {

    public enum Transport implements DescribedValue {
        STREAMABLE_HTTP("Streamable HTTP", "Current MCP HTTP transport (spec 2025-03-26 and later): one endpoint, "
                + "e.g. https://host:8080/mcp"),
        SSE("HTTP+SSE (legacy)", "Deprecated MCP 2024-11-05 transport: Server URL is the SSE endpoint, "
                + "e.g. http://host:8080/sse"),
        STDIO("STDIO", "Launch a local MCP server process and talk to it over stdin/stdout");

        private final String displayName;
        private final String description;

        Transport(final String displayName, final String description) {
            this.displayName = displayName;
            this.description = description;
        }

        @Override
        public String getValue() {
            return name();
        }

        @Override
        public String getDisplayName() {
            return displayName;
        }

        @Override
        public String getDescription() {
            return description;
        }
    }

    public static final PropertyDescriptor TRANSPORT = new PropertyDescriptor.Builder()
            .name("Transport")
            .description("How to reach the MCP server.")
            .required(true)
            .allowableValues(Transport.class)
            .defaultValue(Transport.STREAMABLE_HTTP)
            .build();

    public static final PropertyDescriptor SERVER_URL = new PropertyDescriptor.Builder()
            .name("Server URL")
            .description("Full URL of the MCP endpoint, including its path - e.g. http://localhost:8977/mcp for "
                    + "Streamable HTTP, or http://localhost:8080/sse for the legacy SSE transport.")
            .required(true)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .addValidator(StandardValidators.URL_VALIDATOR)
            .dependsOn(TRANSPORT, Transport.STREAMABLE_HTTP, Transport.SSE)
            .build();

    public static final PropertyDescriptor SSL_CONTEXT_SERVICE = new PropertyDescriptor.Builder()
            .name("SSL Context Service")
            .description("Optional TLS configuration for https Server URLs. A keystore in it is presented as a "
                    + "client certificate (mTLS).")
            .required(false)
            .identifiesControllerService(SSLContextProvider.class)
            .dependsOn(TRANSPORT, Transport.STREAMABLE_HTTP, Transport.SSE)
            .build();

    public static final PropertyDescriptor BEARER_TOKEN = new PropertyDescriptor.Builder()
            .name("Bearer Token")
            .description("Optional token sent as 'Authorization: Bearer <token>' on every HTTP request.")
            .required(false)
            .sensitive(true)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .dependsOn(TRANSPORT, Transport.STREAMABLE_HTTP, Transport.SSE)
            .build();

    public static final PropertyDescriptor COMMAND = new PropertyDescriptor.Builder()
            .name("Command")
            .description("Executable that starts the MCP server, e.g. 'npx', 'uvx' or an absolute path.")
            .required(true)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .dependsOn(TRANSPORT, Transport.STDIO)
            .build();

    public static final PropertyDescriptor COMMAND_ARGUMENTS = new PropertyDescriptor.Builder()
            .name("Command Arguments")
            .description("Arguments for the command, ONE PER LINE (so arguments may contain spaces), e.g.\n"
                    + "-y\n@modelcontextprotocol/server-filesystem\n/data")
            .required(false)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .dependsOn(TRANSPORT, Transport.STDIO)
            .build();

    public static final PropertyDescriptor COMMAND_ENVIRONMENT = new PropertyDescriptor.Builder()
            .name("Command Environment")
            .description("Extra environment variables for the process, one KEY=VALUE per line.")
            .required(false)
            .sensitive(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .dependsOn(TRANSPORT, Transport.STDIO)
            .build();

    public static final PropertyDescriptor CONNECT_TIMEOUT = new PropertyDescriptor.Builder()
            .name("Connect Timeout")
            .description("Maximum time to establish the HTTP connection and complete the MCP initialize handshake.")
            .required(true)
            .defaultValue("10 sec")
            .addValidator(StandardValidators.TIME_PERIOD_VALIDATOR)
            .build();

    public static final PropertyDescriptor REQUEST_TIMEOUT = new PropertyDescriptor.Builder()
            .name("Request Timeout")
            .description("Maximum time to wait for the response to a single MCP request (e.g. one tool call). "
                    + "Long-running tools need a correspondingly long value.")
            .required(true)
            .defaultValue("60 sec")
            .addValidator(StandardValidators.TIME_PERIOD_VALIDATOR)
            .build();

    public static final PropertyDescriptor CLIENT_NAME = new PropertyDescriptor.Builder()
            .name("Client Name")
            .description("Name this client reports in the MCP initialize handshake (clientInfo.name).")
            .required(true)
            .defaultValue("apache-nifi")
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS = List.of(
            TRANSPORT, SERVER_URL, SSL_CONTEXT_SERVICE, BEARER_TOKEN,
            COMMAND, COMMAND_ARGUMENTS, COMMAND_ENVIRONMENT,
            CONNECT_TIMEOUT, REQUEST_TIMEOUT, CLIENT_NAME);

    private static final String CLIENT_VERSION = "0.1.0";
    private static final TypeRef<Map<String, Object>> MAP_TYPE = new TypeRef<>() { };

    private final McpJsonMapper jsonMapper = new JacksonMcpJsonMapper(tools.jackson.databind.json.JsonMapper.builder().build());

    /** Everything needed to build a fresh client; captured once in onEnabled. */
    private volatile ConnectionSettings settings;
    private McpSyncClient client; // guarded by this

    private record ConnectionSettings(Transport transport, String serverUrl, SSLContext sslContext,
                                      Map<String, String> headers, String command, List<String> arguments,
                                      Map<String, String> environment, Duration connectTimeout,
                                      Duration requestTimeout, String clientName) {
    }

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @Override
    public void migrateProperties(final PropertyConfiguration config) {
        // Property names used to be kebab-case ids with a separate display name.
        config.renameProperty("transport", TRANSPORT.getName());
        config.renameProperty("server-url", SERVER_URL.getName());
        config.renameProperty("ssl-context-service", SSL_CONTEXT_SERVICE.getName());
        config.renameProperty("bearer-token", BEARER_TOKEN.getName());
        config.renameProperty("command", COMMAND.getName());
        config.renameProperty("command-arguments", COMMAND_ARGUMENTS.getName());
        config.renameProperty("command-environment", COMMAND_ENVIRONMENT.getName());
        config.renameProperty("connect-timeout", CONNECT_TIMEOUT.getName());
        config.renameProperty("request-timeout", REQUEST_TIMEOUT.getName());
        config.renameProperty("client-name", CLIENT_NAME.getName());
    }

    @Override
    protected PropertyDescriptor getSupportedDynamicPropertyDescriptor(final String propertyDescriptorName) {
        return new PropertyDescriptor.Builder()
                .name(propertyDescriptorName)
                .description("Sent as the HTTP header '" + propertyDescriptorName + "' on every MCP request.")
                .dynamic(true)
                .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
                .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
                .build();
    }

    @OnEnabled
    public void onEnabled(final ConfigurationContext context) {
        settings = readSettings(context);
        try {
            client();
        } catch (final McpClientException e) {
            getLogger().warn("Could not connect to MCP server yet ({}); will retry on first use", describe(e));
        }
    }

    @OnDisabled
    public synchronized void onDisabled() {
        dropClient();
        settings = null;
    }

    @Override
    public List<ConfigVerificationResult> verify(final ConfigurationContext context, final ComponentLog verificationLogger,
                                                 final Map<String, String> variables) {
        final List<ConfigVerificationResult> results = new ArrayList<>();
        McpSyncClient probe = null;
        try {
            probe = connect(readSettings(context));
            results.add(new ConfigVerificationResult.Builder()
                    .verificationStepName("Connect and initialize")
                    .outcome(Outcome.SUCCESSFUL)
                    .explanation("Connected to " + describeServer(probe) + " (protocol "
                            + probe.getCurrentInitializationResult().protocolVersion() + ")")
                    .build());
            if (probe.getServerCapabilities() != null && probe.getServerCapabilities().tools() != null) {
                final int count = listAll(probe::listTools, ListToolsResult::tools, ListToolsResult::nextCursor).size();
                results.add(new ConfigVerificationResult.Builder()
                        .verificationStepName("List tools")
                        .outcome(Outcome.SUCCESSFUL)
                        .explanation("Server exposes " + count + " tool(s)")
                        .build());
            }
        } catch (final Exception e) {
            verificationLogger.warn("MCP verification failed", e);
            results.add(new ConfigVerificationResult.Builder()
                    .verificationStepName("Connect and initialize")
                    .outcome(Outcome.FAILED)
                    .explanation(describe(e))
                    .build());
        } finally {
            if (probe != null) {
                closeQuietly(probe);
            }
        }
        return results;
    }

    @Override
    public McpCallResult callTool(final String toolName, final String argumentsJson) throws McpClientException {
        final Map<String, Object> arguments = parseArguments(argumentsJson);
        final CallToolResult result = execute(c -> c.callTool(new CallToolRequest(toolName, arguments)));
        final String text = joinText(result.content() == null ? List.of() : result.content().stream()
                .map(StandardMcpClientService::textOf).toList());
        final String structured = result.structuredContent() == null ? null : toJson(result.structuredContent());
        return new McpCallResult(toJson(result), text, Boolean.TRUE.equals(result.isError()), structured);
    }

    @Override
    public String listTools() throws McpClientException {
        return toJson(Map.of("tools", execute(c -> listAll(c::listTools, ListToolsResult::tools, ListToolsResult::nextCursor))));
    }

    @Override
    public String listResources() throws McpClientException {
        return toJson(Map.of("resources", execute(c -> listAll(c::listResources, ListResourcesResult::resources,
                ListResourcesResult::nextCursor))));
    }

    @Override
    public McpCallResult readResource(final String uri) throws McpClientException {
        final ReadResourceResult result = execute(c -> c.readResource(new ReadResourceRequest(uri)));
        final String text = joinText(result.contents() == null ? List.of() : result.contents().stream()
                .map(StandardMcpClientService::textOf).toList());
        return new McpCallResult(toJson(result), text, false);
    }

    @Override
    public String listPrompts() throws McpClientException {
        return toJson(Map.of("prompts", execute(c -> listAll(c::listPrompts, ListPromptsResult::prompts,
                ListPromptsResult::nextCursor))));
    }

    @Override
    public McpCallResult getPrompt(final String promptName, final String argumentsJson) throws McpClientException {
        final Map<String, Object> arguments = parseArguments(argumentsJson);
        final GetPromptResult result = execute(c -> c.getPrompt(new GetPromptRequest(promptName, arguments)));
        final String text = joinText(result.messages() == null ? List.of() : result.messages().stream()
                .map(m -> textOf(m.content())).toList());
        return new McpCallResult(toJson(result), text, false);
    }

    @Override
    public String serverDescription() {
        final McpSyncClient current;
        synchronized (this) {
            current = client;
        }
        return current == null ? "" : describeServer(current);
    }

    @Override
    public String toString() {
        return "StandardMcpClientService[id=" + getIdentifier() + "]";
    }

    // ---------------------------------------------------------------------------------------------

    private <T> T execute(final Function<McpSyncClient, T> request) throws McpClientException {
        final McpSyncClient current = client();
        try {
            return request.apply(current);
        } catch (final McpError e) {
            // The server answered with a JSON-RPC error (unknown tool, bad params...): the session
            // itself is fine, keep it.
            throw new McpClientException("MCP server returned an error: " + describe(e), e);
        } catch (final RuntimeException e) {
            // Transport-level: timeout, connection refused, session expired after a server restart.
            // Drop the session so the next call starts a fresh one instead of failing forever.
            invalidate(current);
            throw new McpClientException("MCP request failed: " + describe(e), e);
        }
    }

    private synchronized McpSyncClient client() throws McpClientException {
        if (client != null) {
            return client;
        }
        final ConnectionSettings current = settings;
        if (current == null) {
            throw new McpClientException("MCP Client Service is not enabled");
        }
        try {
            client = connect(current);
            getLogger().info("Connected to MCP server {}", describeServer(client));
            return client;
        } catch (final RuntimeException e) {
            throw new McpClientException("Failed to connect to MCP server: " + describe(e), e);
        }
    }

    private synchronized void invalidate(final McpSyncClient failed) {
        // Only drop the session the failed call actually used - another thread may already have
        // replaced it with a fresh one.
        if (client == failed) {
            dropClient();
        }
    }

    private synchronized void dropClient() {
        if (client != null) {
            closeQuietly(client);
            client = null;
        }
    }

    private McpSyncClient connect(final ConnectionSettings s) {
        final McpSyncClient newClient = McpClient.sync(buildTransport(s))
                .clientInfo(new McpSchema.Implementation(s.clientName(), CLIENT_VERSION))
                .initializationTimeout(s.connectTimeout())
                .requestTimeout(s.requestTimeout())
                .build();
        try {
            newClient.initialize();
            return newClient;
        } catch (final RuntimeException e) {
            closeQuietly(newClient);
            throw e;
        }
    }

    private McpClientTransport buildTransport(final ConnectionSettings s) {
        if (s.transport() == Transport.STDIO) {
            final ServerParameters parameters = ServerParameters.builder(s.command())
                    .args(s.arguments())
                    .env(s.environment())
                    .build();
            final StdioClientTransport transport = new StdioClientTransport(parameters, jsonMapper);
            transport.setStdErrorHandler(line -> getLogger().debug("MCP server stderr: {}", line));
            return transport;
        }

        final URI uri = URI.create(s.serverUrl());
        final String base = uri.getScheme() + "://" + uri.getRawAuthority();
        final String path = (uri.getRawPath() == null || uri.getRawPath().isEmpty() ? "/" : uri.getRawPath())
                + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery());
        final McpSyncHttpClientRequestCustomizer headers = (builder, method, endpoint, body, ctx) ->
                s.headers().forEach(builder::header);

        if (s.transport() == Transport.SSE) {
            return HttpClientSseClientTransport.builder(base)
                    .sseEndpoint(path)
                    .jsonMapper(jsonMapper)
                    .connectTimeout(s.connectTimeout())
                    .customizeClient(b -> applySsl(b, s))
                    .httpRequestCustomizer(headers)
                    .build();
        }
        return HttpClientStreamableHttpTransport.builder(base)
                .endpoint(path)
                .jsonMapper(jsonMapper)
                .connectTimeout(s.connectTimeout())
                .customizeClient(b -> applySsl(b, s))
                .httpRequestCustomizer(headers)
                .build();
    }

    private static void applySsl(final java.net.http.HttpClient.Builder builder, final ConnectionSettings s) {
        if (s.sslContext() != null) {
            builder.sslContext(s.sslContext());
        }
    }

    private ConnectionSettings readSettings(final ConfigurationContext context) {
        final Transport transport = Transport.valueOf(context.getProperty(TRANSPORT).getValue());

        final Map<String, String> headers = new LinkedHashMap<>();
        String serverUrl = null;
        SSLContext sslContext = null;
        String command = null;
        List<String> arguments = List.of();
        Map<String, String> environment = Map.of();

        if (transport == Transport.STDIO) {
            command = context.getProperty(COMMAND).evaluateAttributeExpressions().getValue();
            arguments = lines(context.getProperty(COMMAND_ARGUMENTS).evaluateAttributeExpressions().getValue());
            environment = new LinkedHashMap<>();
            for (final String line : lines(context.getProperty(COMMAND_ENVIRONMENT).getValue())) {
                final int eq = line.indexOf('=');
                if (eq <= 0) {
                    throw new IllegalArgumentException("Command Environment line is not KEY=VALUE: " + line);
                }
                environment.put(line.substring(0, eq).trim(), line.substring(eq + 1));
            }
        } else {
            serverUrl = context.getProperty(SERVER_URL).evaluateAttributeExpressions().getValue();
            final SSLContextProvider sslProvider =
                    context.getProperty(SSL_CONTEXT_SERVICE).asControllerService(SSLContextProvider.class);
            sslContext = sslProvider == null ? null : sslProvider.createContext();

            context.getProperties().keySet().stream()
                    .filter(PropertyDescriptor::isDynamic)
                    .forEach(d -> headers.put(d.getName(),
                            context.getProperty(d).evaluateAttributeExpressions().getValue()));
            final String token = context.getProperty(BEARER_TOKEN).evaluateAttributeExpressions().getValue();
            if (token != null && !token.isBlank()) {
                headers.put("Authorization", "Bearer " + token.trim());
            }
        }

        return new ConnectionSettings(transport, serverUrl, sslContext, Map.copyOf(headers), command, arguments,
                environment,
                Duration.ofMillis(context.getProperty(CONNECT_TIMEOUT).asTimePeriod(TimeUnit.MILLISECONDS)),
                Duration.ofMillis(context.getProperty(REQUEST_TIMEOUT).asTimePeriod(TimeUnit.MILLISECONDS)),
                context.getProperty(CLIENT_NAME).getValue());
    }

    private Map<String, Object> parseArguments(final String argumentsJson) throws McpClientException {
        if (argumentsJson == null || argumentsJson.isBlank()) {
            return Map.of();
        }
        try {
            final Map<String, Object> parsed = jsonMapper.readValue(argumentsJson, MAP_TYPE);
            return parsed == null ? Map.of() : parsed;
        } catch (final Exception e) {
            throw new McpClientException("Arguments are not a JSON object: " + describe(e), e);
        }
    }

    private String toJson(final Object value) throws McpClientException {
        try {
            return jsonMapper.writeValueAsString(value);
        } catch (final Exception e) {
            throw new McpClientException("Failed to serialize MCP result: " + describe(e), e);
        }
    }

    /** Follows {@code nextCursor} until the server stops returning one. */
    private static <R, T> List<T> listAll(final Function<String, R> page, final Function<R, List<T>> items,
                                          final Function<R, String> nextCursor) {
        final List<T> all = new ArrayList<>();
        String cursor = null;
        do {
            final R result = page.apply(cursor);
            if (items.apply(result) != null) {
                all.addAll(items.apply(result));
            }
            cursor = nextCursor.apply(result);
        } while (cursor != null && !cursor.isEmpty());
        return all;
    }

    private static String textOf(final Object content) {
        if (content instanceof McpSchema.TextContent text) {
            return text.text();
        }
        if (content instanceof McpSchema.EmbeddedResource embedded) {
            return textOf(embedded.resource());
        }
        if (content instanceof McpSchema.TextResourceContents resource) {
            return resource.text();
        }
        return null; // images, audio, blobs: only available in the full JSON result
    }

    private static String joinText(final List<String> parts) {
        return String.join("\n", parts.stream().filter(p -> p != null).toList());
    }

    private static List<String> lines(final String value) {
        if (value == null) {
            return List.of();
        }
        return value.lines().map(String::strip).filter(l -> !l.isEmpty()).toList();
    }

    private static String describeServer(final McpSyncClient c) {
        final McpSchema.Implementation info = c.getServerInfo();
        return info == null ? "" : info.name() + "/" + info.version();
    }

    private void closeQuietly(final McpSyncClient c) {
        try {
            if (!c.closeGracefully()) {
                c.close();
            }
        } catch (final RuntimeException e) {
            getLogger().debug("Error closing MCP client", e);
        }
    }

    static String describe(final Throwable t) {
        Throwable current = t;
        while (current != null) {
            if (current.getMessage() != null) {
                return current.getClass().getSimpleName() + ": " + current.getMessage();
            }
            current = current.getCause();
        }
        return t.getClass().getSimpleName();
    }
}
