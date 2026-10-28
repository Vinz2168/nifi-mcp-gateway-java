# NiFi MCP Client

NiFi as an **MCP client**: a flow calls the tools, reads the resources and renders the prompts of
any remote MCP server, one request per FlowFile. Independent of the two sibling gateways (which
make NiFi an MCP *server*) - it only shares the build and the MCP Java SDK version.

| Component | Type | Role |
|---|---|---|
| `StandardMcpClientService` | Controller Service | Holds one MCP session to a remote server, shared by all processors that reference it |
| `InvokeMcpServer` | Processor | Performs one MCP request per FlowFile (or on schedule, with no incoming connection) |

## StandardMcpClientService

| Property | Default | Notes |
|---|---|---|
| Transport | Streamable HTTP | `Streamable HTTP`, `HTTP+SSE (legacy)`, `STDIO` |
| Server URL | | Full endpoint URL incl. path, e.g. `http://host:8977/mcp` (HTTP transports) |
| SSL Context Service | | Optional; a keystore in it is presented as client certificate (mTLS) |
| Bearer Token | | Sensitive; sent as `Authorization: Bearer ...` |
| Command / Command Arguments / Command Environment | | STDIO only. Arguments one per line, environment `KEY=VALUE` per line |
| Connect Timeout | 10 sec | Connection + `initialize` handshake |
| Request Timeout | 60 sec | Per request - raise it for slow tools |
| Client Name | apache-nifi | `clientInfo.name` in the handshake |
| *dynamic properties* | | Sent as HTTP headers on every request (sensitive values supported) |

- **Verify** (the ✓ button in the service's configuration dialog) connects, runs `initialize`
  and counts the server's tools without enabling anything.
- The session is opened in `onEnabled`, but a server that is down at that moment does **not**
  block enabling - the service connects lazily on the first call.
- A transport-level failure (timeout, connection refused, session unknown after a server
  restart) drops the session and the next call reconnects. A JSON-RPC error answered by the
  server (e.g. unknown tool) keeps it. Calls are never retried automatically, since a tool call
  is not necessarily idempotent: route `failure` back if you want retries.
- The service is a **restricted component** (`execute code`): with STDIO it launches a local
  command as the NiFi user.

## InvokeMcpServer

| Property | Default | Notes |
|---|---|---|
| MCP Client Service | | |
| Operation | Call Tool | `Call Tool`, `Read Resource`, `Get Prompt`, `List Tools`, `List Resources`, `List Prompts` |
| Tool Name / Prompt Name / Resource URI | | Expression Language (FlowFile attributes) |
| Arguments Source | FlowFile Content | Or `Arguments Property` |
| Arguments | | JSON object, EL enabled - escape substituted values with `:escapeJson()` |
| Output Content | Full Result (JSON) | Or `Text Only`: just the text parts, e.g. a tool's JSON payload ready for record processors. Or `Structured Content (JSON)` (Call Tool only): the tool's `structuredContent`, falling back to the text parts when the server sends none |

| Relationship | Content |
|---|---|
| `success` | The MCP result (new FlowFile, inherits the input's attributes) |
| `tool error` | Call Tool only: the tool answered `isError=true`; its result usually explains why |
| `original` | The input FlowFile, when a result was obtained |
| `failure` | The input FlowFile, penalized, when no result was obtained (unreachable server, timeout, JSON-RPC error, non-object arguments); see `mcp.error.message` |

Attributes written: `mcp.operation`, `mcp.target`, `mcp.is.error`, `mcp.server`,
`mcp.duration.ms`, `mcp.error.message` (failure only), `mime.type`.

With **no incoming connection** the processor works as a source: each scheduled run performs
the request (use `Arguments Property`) and emits only the result - handy for polling a tool or
a resource, or for periodic `List Tools` discovery. On failure in this mode it just yields.

## Example: NiFi calling its own MCP gateway

`GenerateFlowFile` (`{"query": "orders"}`) → `InvokeMcpServer` (Call Tool `search_flow`,
Output `Text Only`) → `EvaluateJsonPath` ..., with the client service pointing at
`http://localhost:8977/mcp` - the ReportingTask gateway of capability 1.

## Tests

- `InvokeMcpServerTest` - processor routing/attributes against a hand-rolled fake service.
- `StandardMcpClientServiceTest` - real wire protocol against an in-process MCP Java SDK server
  on Jetty: tools, tool errors, JSON-RPC errors, resources, prompts, headers/bearer, verify,
  lazy connect while the server is down, reconnect after a server restart.
- Verified end-to-end (2026-10-13) in a real `apache/nifi:2.9.0` container with the e2e
  harness in `../test`, both NARs staged: the client service verified and enabled against the
  in-NiFi gateway (77 tools listed), and `InvokeMcpServer` exercised on `success` (`search_flow`,
  `get_nifi_version`), `tool error` (`get_processor_details` on a missing id), `failure`
  (unknown tool) and source-mode `List Tools`.
