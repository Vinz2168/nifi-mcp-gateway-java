# NiFi MCP Gateway (Java, in-JVM)

Three independent MCP capabilities for Apache NiFi, sharing only build infrastructure (see the
root `pom.xml`'s multi-module layout). Neither depends on the other - pick the one that matches
the direction you need:

1. **`nifi-mcp-gateway-reporting-task` / `nifi-mcp-gateway-nar`** - *NiFi exposed to an agent.*
   Embeds an MCP server directly inside NiFi as a **ReportingTask**, so an MCP client can drive
   NiFi's own administrative REST API remotely: list/create/start/stop processors, connections,
   controller services, process groups, and more (71 tools total). Documented in the rest of
   **this file**.
2. **`nifi-mcp-flow-gateway` / `nifi-mcp-flow-gateway-nar`** - *a flow exposed as an agent's
   tool.* The other direction: a NiFi flow you build on the canvas *becomes* an MCP tool. A
   Controller Service (`StandardMcpServerService`) hosts the embedded MCP server; a processor
   pair (`McpToolRequest`/`McpToolResponse`) lets any flow - a query, a transformation, a call to
   another system - serve as that tool's implementation, cluster-ready via a stateless MCP
   endpoint. Documented in
   **[`nifi-mcp-flow-gateway/README.md`](nifi-mcp-flow-gateway/README.md)**.
3. **`nifi-mcp-client` / `nifi-mcp-client-nar`** - *NiFi as an MCP client.* The opposite
   direction again: a flow *consumes* any remote MCP server (Streamable HTTP, legacy SSE or a
   local STDIO process). A Controller Service (`StandardMcpClientService`) holds the session;
   the `InvokeMcpServer` processor calls tools, reads resources and gets prompts per FlowFile.
   Documented in **[`nifi-mcp-client/README.md`](nifi-mcp-client/README.md)**.

## Agent skill

[`skills/nifi-mcp-gateway/SKILL.md`](skills/nifi-mcp-gateway/SKILL.md) is an agent skill that
tells an AI agent when and how to use the gateway's tools safely (phases, dry run, revisions,
flow-as-code). To install it for Claude Code:

```bash
cp -r skills/nifi-mcp-gateway ~/.claude/skills/
```

## Capability 1: embedded MCP server (ReportingTask)

Not a ControllerService: NiFi Python doesn't support Controller Services at all, and even in
Java, ReportingTasks are the extension point meant for "always-on background capability, not
tied to the flow graph" - unlike a ControllerService a ReportingTask doesn't need any processor
to reference it, it's added directly under `Controller Settings -> Reporting Tasks`.

It is the in-JVM counterpart to `../NiFi-MCP-Server-cloudera` (a standalone Python MCP server
that talks to NiFi remotely). This project reuses the same idea and the same REST endpoints,
but runs inside NiFi's own JVM and authenticates back to NiFi's own REST API via mTLS instead
of a Knox/bearer token.

## ✅ Tested end-to-end against a real NiFi 2.9.0 (2026-09-13)

This was built, deployed into an `apache/nifi:2.9.0` Docker container, and driven through the
real NiFi REST API and the real MCP wire protocol. Confirmed working:

- `mvn clean package` produces a valid NAR; NiFi loads it with zero errors
  (`Loaded extensions for io.vlombardo.nifi.mcp:nifi-mcp-gateway-nar:...`).
- The Reporting Task type is listed via `GET /nifi-api/flow/reporting-task-types` and creatable
  via `POST /nifi-api/controller/reporting-tasks`.
- The `SSL Context Service` property correctly filters to services implementing
  `SSLContextProvider` (confirmed `StandardRestrictedSSLContextService` qualifies).
- Setting properties and starting the task moves it to `RUNNING` with the embedded Jetty server
  actually binding its configured port (`NiFi MCP Gateway listening on 0.0.0.0:8977/mcp`).
- A real MCP client round trip against `http://host:8977/mcp` works: `initialize` handshake,
  `tools/list` (all tools with correct names/descriptions/schemas - 9 in the initial read-only
  pass, all **58** after the full tool-set extension below, with `Enable Write Operations=true`),
  and `tools/call` (correct JSON-RPC envelope, arguments passed through, `CallToolResult`
  correctly shaped on both success and error paths).
- The ported guidance tools (`analyze_flow_build_request`, `get_recommended_workflow`) were
  called for real end-to-end - they don't touch NiFi's REST API, so they work regardless of the
  mTLS caveat below - and correctly reproduced the Python implementation's pattern-matching and
  naming heuristics (e.g. "Stream Kafka to S3" -> Kafka to S3 template; "Load CSV files into
  PostgreSQL" -> "Database Integration" process group name, matching Python's substring match on
  "sql" inside "postgresql").

Three real bugs were caught and fixed by this testing (not just theoretical review):

1. **`@OnScheduled` receives `ConfigurationContext`, not `ReportingContext`** for a
   ReportingTask (`ReportingContext` is only passed to `onTrigger`). Wrong parameter type made
   NiFi skip the method entirely via reflection, silently.
2. **Jackson 3's databind still depends on `com.fasterxml.jackson.core:jackson-annotations`**
   (the old Jackson 2 groupId - annotations were never forked into a v3 release) at a version
   newer than what our own Jackson 2 `jackson-databind` pulls in transitively. Maven's "nearest
   wins" mediation picked the older one, and `JacksonAnnotationIntrospector`'s static initializer
   threw `NoClassDefFoundError: com/fasterxml/jackson/annotation/JsonSerializeAs` at runtime.
   Fixed by pinning `jackson-annotations:2.22` in `dependencyManagement`.
3. **Jetty version/EE-line must match what NiFi itself bundles.** NiFi 2.9.0 runs on Jetty
   **12.1.8 / Jakarta Servlet EE11**. This project originally used Jetty 12.0.21 / EE10, which -
   despite being internally consistent in this project's own dependency tree - threw
   `NoSuchMethodError: Environment.ensure(String)` at runtime because NiFi's own framework
   classloader chain already provides (a different) Jetty. Fixed by matching NiFi's exact
   version/EE-line (`jetty.version=12.1.8`, `org.eclipse.jetty.ee11:jetty-ee11-servlet`).
4. **MCP server tool capabilities must be declared explicitly**: `McpServer.sync(...).build()`
   without `.capabilities(ServerCapabilities.builder().tools(true).build())` throws
   `IllegalStateException("Server must be configured with tool capabilities")` the first time
   `addTool()` is called.

## ✅✅ Full functional test: all 71 tools, genuine mTLS, real NiFi data (2026-09-13)

Going further than the plumbing test above: a real CA/server/client certificate chain was
generated, NiFi was started with `AUTH=tls` (genuine two-way SSL, not the single-user shortcut),
the client certificate's identity was granted real NiFi access policies via the REST API, and
every one of the 71 tools was called through the actual MCP protocol against real NiFi entities
(a process group, processors, a connection with queued flowfiles, a controller service, ports,
parameter contexts, provenance events) that the test script creates, exercises, and cleans up.

**Result: 117/117 calls PASS, 0 FAIL, 0 SKIP - true 100% coverage, reproduced across independent
runs on freshly rebuilt environments.** All 71 tools exercised, including the two hardest to
reach: `replay_flowfile_from_provenance` (needs a provenance event whose `replayAvailable` is
true) and `reset_counter` (needs an actual counter to exist - NiFi has none by default).

Two real bugs were found and fixed this way:

1. `start_new_flow` read the root process group's id from the wrong JSON path (`.id` instead of
   `.processGroupFlow.id`), always resolving to empty and failing with "Ambiguous URI empty segment".
2. `replay_flowfile_from_provenance` called `POST provenance-events/{id}/replays` - ported
   faithfully from the Python client, but that endpoint **does not exist** on NiFi's REST API
   (confirmed 404 against a real NiFi 2.9.0, so the Python original has the same latent bug,
   untested until now). The real endpoint is the collection resource
   `POST provenance-events/replays` with the event id in the JSON body (`{"eventId": ...}`), not
   the URL path - confirmed 201 with an actual successful replay.

Getting to the two hardest tools also required understanding two non-obvious pieces of real NiFi
behavior (confirmed via raw `curl`, ruling out gateway bugs):
- NiFi refuses to serve flowfile/provenance **content** for a flowfile that has no bytes
  ("Cannot create Provenance Event Record because FlowFile Size is not set" / "Output Content
  Claim not specified") - fixed by configuring `GenerateFlowFile` with a non-zero `File Size`.
- A provenance `CREATE` event (the first event, from the source processor) can never be replayed
  - it structurally has no source connection (`sourceConnectionIdentifier: "No Value"`). Only a
  downstream event (e.g. a `DROP` from a processor that consumed the flowfile from a real,
  still-existing connection) has `replayAvailable: true`. That, in turn, required noticing that
  `LogAttribute`'s `success` relationship must be explicitly auto-terminated or the processor
  stays `INVALID` and silently never runs at all.

The test scripts are in `test/`, meant to be run in order:

1. `generate_certs.sh` - generates a throwaway CA + server + client certificate under
   `/tmp/nifi-mcp-certs` (only needs to be re-run if that directory is gone, e.g. after a reboot).
2. `setup_env.sh` - builds the whole environment from scratch: a fresh `apache/nifi:2.9.0`
   Docker container with real `AUTH=tls`, grants the client certificate's identity the NiFi
   access policies it needs, deploys the NAR from `nifi-mcp-gateway-nar/target/`, and starts the
   Reporting Task. Idempotent - re-run any time after rebuilding the NAR to get a fresh,
   fully-authorized environment in about a minute. Requires Docker.
3. `test_all_tools.py` - drives every one of the 71 tools through the real MCP protocol
   (`pip install requests` if needed) and prints a PASS/FAIL/SKIP summary.

Reuse all three for regression testing after future changes to this project.

What was **not** re-exercised here: multi-node clustering (`list_cluster_nodes`/
`get_cluster_summary` were confirmed to gracefully report `{"clustered": false}` on this
standalone instance, but not tested against an actual cluster).

## How it works

1. `McpGatewayReportingTask.onScheduled()` builds an `SSLContext` from a configured
   `SSLContextProvider` controller service (client cert + truststore for mTLS).
2. It builds a plain REST client (`NiFiApiClient`, `java.net.http.HttpClient`) pointed at this
   NiFi node's own API (default `https://localhost:8443/nifi-api`).
3. It starts an embedded Jetty server hosting the MCP Java SDK's Streamable HTTP transport
   servlet, and registers 9 read-only tools (`McpToolRegistrar`) whose handlers just call
   `NiFiApiClient` and return the JSON.
4. `onStopped()` shuts the MCP server and Jetty down cleanly.
5. `onTrigger()` (the periodic tick every ReportingTask has) is intentionally a no-op - all the
   work happens once, at start, in a background server that keeps running on its own.

Because every tool call is a normal HTTPS request to NiFi's own REST API, **authorization is
whatever NiFi already enforces for that endpoint** - this task has no elevated/internal access.
Whatever policies the client certificate's DN has are exactly what an MCP client connected to
this gateway can see or do.

## Tools included: full parity with the Python server, including the diagnostics branch (71 tools)

Ported 1:1 from two sources:
- `../NiFi-MCP-Server-cloudera/src/nifi_mcp_server/{server,client,best_practices,flow_builder}.py`
  (the `main` branch: 58 tools), minus two Knox/env-var specific tools (`check_configuration`,
  `get_setup_instructions`) that have no equivalent in this mTLS/PropertyDescriptor-based design.
- The `flowfile-provenance-diagnostics-tools` branch of `../NiFi-MCP-Server/` (13 more tools:
  flowfile queue/provenance debugging and operational diagnostics).

Verified via real `tools/list` calls against a running NiFi 2.9.0 - see "Tested end-to-end" above.

**Always available (22 read-only + guidance tools):** `get_nifi_version`, `get_root_process_group`,
`list_processors`, `list_connections`, `get_bulletins`, `list_parameter_contexts`,
`get_controller_services`, `get_processor_types`, `search_flow`, `get_connection_details`,
`get_processor_details`, `list_input_ports`, `list_output_ports`, `get_processor_state`,
`check_connection_queue`, `get_flow_summary`, `analyze_flow_build_request`,
`get_best_practices_guide`, `get_recommended_workflow`, `get_controller_service_details`,
`find_controller_services_by_type`, `get_flow_health_status`.

**Gated behind `Enable Write Operations` (36 tools, default off - mirrors `NIFI_READONLY` in the
Python server):** processor lifecycle (`start_processor`, `stop_processor`, `create_processor`,
`update_processor_config`, `delete_processor`, `terminate_processor`), connections
(`create_connection`, `delete_connection`, `empty_connection_queue`), controller services
(`enable_controller_service`, `disable_controller_service`, `create_controller_service`,
`update_controller_service_properties`, `delete_controller_service`), process groups
(`start_new_flow`, `create_process_group`, `update_process_group_name`, `delete_process_group`),
ports (`create_input_port`, `create_output_port`, `update_input_port`, `update_output_port`,
`delete_input_port`, `delete_output_port`, `start_input_port`, `stop_input_port`,
`start_output_port`, `stop_output_port`), parameter contexts (`get_parameter_context_details`,
`create_parameter_context`, `update_parameter_context`, `delete_parameter_context`,
`apply_parameter_context_to_process_group`), and bulk operations
(`start_all_processors_in_group`, `stop_all_processors_in_group`,
`enable_all_controller_services_in_group`).

**Also gated behind `Enable Write Operations` (2 tools, from the diagnostics branch):**
`replay_flowfile_from_provenance`, `reset_counter`.

**Also always available (11 tools, from the diagnostics branch) - FlowFile queue & provenance
debugging:** `list_queue_flowfiles`, `get_flowfile_details`, `get_flowfile_content`,
`search_provenance`, `get_provenance_event_details`, `get_provenance_event_content`; and
operational diagnostics: `get_system_diagnostics`, `get_processor_diagnostics`,
`get_cluster_summary`, `list_cluster_nodes` (returns `{"clustered": false}` gracefully on a
standalone instance instead of erroring), `list_counters`.

The flow-pattern library (`FlowPatternLibrary`, 12 templates: SQL Server to Iceberg, Kafka to S3,
REST API to Database, database/file/object-storage/streaming/FTP variants, data transformation,
log aggregation) and the best-practices text guide were ported faithfully in content, with
decorative box-drawing characters/emoji simplified to plain ASCII.

Add more tools by copying the pattern in `McpToolRegistrar` and a matching method in
`NiFiApiClient` (endpoint paths for anything not yet ported are in `client.py`).

## Build

```bash
mvn -f nifi-mcp-gateway-java clean package
```

Produces `nifi-mcp-gateway-nar/target/nifi-mcp-gateway-nar-0.1.0-SNAPSHOT.nar`. Requires Java 21+
and network access to Maven Central (NiFi API jars, the MCP SDK, Jetty, Jackson).

## Deploy

Drop the NAR into NiFi 2.x's **NAR auto-load directory** - note this is `nar_extensions` by
default (`nifi.nar.library.autoload.directory` in `nifi.properties`), **not** `extensions/`
(that path doesn't get auto-loaded; only static NARs already unpacked into `lib/` are):

```bash
cp nifi-mcp-gateway-nar/target/*.nar $NIFI_HOME/nar_extensions/
```

No restart needed - NiFi's `NarAutoLoader` picks it up live. It shows up as "McpGatewayReportingTask"
under Controller Settings → Reporting Tasks → Add.

## Unsecured NiFi over plain HTTP (development)

For a local, unsecured NiFi (`nifi.web.http.port` set, no HTTPS, no login) set **NiFi API Base
URL** to `http://127.0.0.1:8080/nifi-api` and leave **SSL Context Service** unset: it is only
required when the URL is `https://` (the task is invalid otherwise). There is no NiFi-side
authorization in this mode, so **Enable Write Operations**, phases and dry run are the only
guards: keep the MCP endpoint bound to `127.0.0.1`. Tested against NiFi 2.13.0.

## mTLS setup (the part that needs a human decision, not just code)

You need an identity NiFi will recognize when this task calls back into itself:

1. **Generate (or reuse) a client certificate** for this purpose - e.g. with the NiFi
   Toolkit (`tls-toolkit`) or your existing PKI. Give it a distinct DN, e.g.
   `CN=nifi-mcp-gateway, OU=NiFi`.
2. **Create/point an `SSLContextService`** (Controller Settings → Controller Services →
   `StandardRestrictedSSLContextService` or `StandardSSLContextService`) at:
   - a **keystore** containing that client certificate + private key,
   - a **truststore** that trusts NiFi's own server certificate (often the same truststore
     NiFi's own `nifi.properties` already points to).
3. **Grant that DN NiFi access policies** (Global Menu → Users → add the DN as a user, then
   Policies) for at least:
   - `view the flow` (root process group, or narrower if you scope it),
   - `view the component` on whatever process groups/processors you want visible,
   - `view the controller` if you use `get_controller_services()` at the controller level.

   Read-only policies are enough for the current tool set. If you later add write tools,
   grant only the specific `modify the component` / `modify the data` policies those tools need
   - don't grant broad write access just because it's convenient.
4. In the Reporting Task's configuration, set **SSL Context Service** to the service from
   step 2, and **NiFi API Base URL** to `https://localhost:<https-port>/nifi-api` (check
   `nifi.web.https.port` in `nifi.properties`). Make sure the client certificate's SAN/CN
   resolves consistently with whatever hostname you put in that URL, or hostname verification
   will fail (this is exactly what happened in the "not exercised end-to-end" test above -
   don't reuse NiFi's own server keystore as a stand-in client cert in a real deployment).
   Leave **Enable Write Operations** at its default (`false`) until you've verified read-only
   access works end-to-end; only flip it once the certificate's identity has been granted the
   specific write policies the tools you intend to use actually need.
5. Start the Reporting Task. Verify from the same host:
   ```bash
   curl --cert client.crt --key client.key --cacert nifi-ca.crt \
        https://localhost:8443/nifi-api/flow/about
   ```
   should succeed with the same cert before expecting the Reporting Task to work - it rules out
   cert/policy problems independently of anything in this code.
6. Test the MCP endpoint itself with a real handshake:
   ```bash
   curl -s -X POST http://127.0.0.1:8977/mcp \
        -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
        -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1.0"}}}'
   ```
   Grab the `Mcp-Session-Id` response header and reuse it (`-H "Mcp-Session-Id: <id>"`) for a
   `tools/call` request to `get_nifi_version` - if it comes back without `isError`, the whole
   chain (Jetty → MCP protocol → mTLS → NiFi REST API → authorization) is working.
