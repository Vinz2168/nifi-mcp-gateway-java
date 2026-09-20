# NiFi MCP Flow Gateway

Lets a NiFi flow *become* an MCP tool, instead of NiFi being driven by an MCP client from the
outside. This is a separate capability from [`../nifi-mcp-gateway-reporting-task`](../README.md)
(which embeds an MCP server that calls back into NiFi's own REST API to inspect/manage the flow)
- this module has no dependency on that one or its `NiFiApiClient`. The only thing shared is the
root `pom.xml`'s pinned dependency versions (mcp-core, Jetty 12/EE11, Jackson).

Three components, all in this one NAR:

- **`StandardMcpServerService`** (Controller Service) - embeds Jetty + an MCP server
  (`McpSyncServer`, Streamable HTTP) and the request/response correlation bookkeeping. One
  instance = one bind address/port = one MCP server. Single-node by default, with optional
  multi-node cluster support (see "Optional cluster mode" below).
- **`McpToolRequest`** (Processor) - registers one MCP tool on the configured
  `StandardMcpServerService` and, on every `onTrigger`, polls for the next invocation of that
  tool. Emits one FlowFile per invocation on `success`: content is the tool call's arguments as a
  JSON object, attributes `mcp.correlation.id` and `mcp.tool.name` identify the call.
- **`McpToolResponse`** (Processor) - reads a FlowFile's content as the tool's response and its
  `mcp.correlation.id` attribute (configurable, but defaults to the same name `McpToolRequest`
  writes) to complete that invocation, unblocking the MCP client that made the call.

## Wiring example: one tool ("echo")

1. Add a **`StandardMcpServerService`** controller service (Process Group level or higher).
   Recommended values for local development:

   | Property | Value | Why |
   |---|---|---|
   | MCP Server Bind Address | `127.0.0.1` | Don't expose the dev instance beyond the host. |
   | MCP Server Port | `8979` | Project default - distinct from the ReportingTask's `8977`, so both capabilities can run side by side in the same NiFi instance. |
   | Invocation Timeout (ms) | `30000` | Comfortably longer than the echo flow below; raise it for slower flows. |

   Enable the service.

2. Drop an **`McpToolRequest`** processor on the canvas.
   - **MCP Server Service** -> the service from step 1.
   - **Tool Name** -> `echo`.
   - **Tool Description** -> `Echoes the "text" argument back unchanged.`
   - **Input Schema (JSON Schema)** -> `{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}`
   - **Poll Timeout (ms)** -> leave at `1000`, and set the processor's own run schedule to
     something short (e.g. `0 sec` / CPU-bound, or `1 sec` timer-driven) - each tick is one poll,
     so a short schedule keeps invocation latency low.

3. Connect `McpToolRequest`'s `success` relationship to whatever does the actual work. For the
   echo example, that's nothing at all: connect it straight to an **`McpToolResponse`** processor,
   since the FlowFile's content (the arguments JSON) is already the echo response we want to send
   back.

4. Drop an **`McpToolResponse`** processor.
   - **MCP Server Service** -> the *same* service instance from step 1.
   - **Correlation ID Attribute** -> leave at the default (`mcp.correlation.id`) - it already
     matches what `McpToolRequest` wrote in step 2.
   - **Is Error Attribute** -> leave at the default (`mcp.is.error`); the echo flow never sets it,
     so every response is a successful `tools/call` result.
   - Connect its `success` and `failure` relationships onward (e.g. to `LogAttribute` or
     auto-terminate them) - `McpToolResponse` does not retry or re-route on its own.

5. Start both processors and the controller service. `tools/list` on the MCP server now includes
   `echo`; calling it with `{"text":"hi"}` produces one FlowFile through `McpToolRequest`, which
   (in this trivial example) becomes the response FlowFile `McpToolResponse` reads straight back.

For anything less trivial than echo, put real processors between the two - transform the
arguments JSON, call out to something, build a response JSON - as long as whatever reaches
`McpToolResponse` still carries the original `mcp.correlation.id` attribute untouched.

## Defining an output schema (structured responses)

By default a tool's response is unstructured text: whatever JSON string ends up in the FlowFile
content that reaches `McpToolResponse`, sent back as one text content block. MCP also lets a tool
declare an **output schema**, so the client (or the model driving it) knows the shape of a
successful result upfront, and can receive it as MCP `structuredContent` instead of only text.

Two properties, one on each processor, work together:

- **`McpToolRequest`'s "Output Schema (JSON Schema)"** - optional. A raw JSON Schema object
  describing a *successful* response, e.g.
  ```json
  {"type":"object","properties":{"echoed":{"type":"string"}},"required":["echoed"]}
  ```
  Leave it unset for tools that don't need this - the tool still works, `tools/list` just won't
  advertise a shape for the result. Setting it registers the schema on the tool via
  `Tool.outputSchema(...)`; it does **not** by itself change how responses are sent.
- **`McpToolResponse`'s "Structured Content"** - a boolean, `false` by default. This is what
  actually changes the wire format: when `true`, the FlowFile's content is sent back as MCP's
  `structuredContent` (in addition to the same JSON serialized as text, for older clients that
  only read unstructured content) instead of as text-only.

Nothing here checks that the two agree - `McpToolResponse` will happily send `structuredContent`
that doesn't validate against the schema `McpToolRequest` advertised, because validating that
would mean giving `McpToolResponse` a copy of the schema (or a lookup back into the controller
service to fetch it), which isn't done. In practice: set the Output Schema to describe what the
flow between the two processors actually produces, turn on Structured Content on
`McpToolResponse`, and keep both in sync by hand when either changes.

For the echo example above, that's:

1. On `McpToolRequest`, set **Output Schema (JSON Schema)** to
   `{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}` (matching the
   Input Schema, since echo returns exactly what it received).
2. On `McpToolResponse`, set **Structured Content** to `true`.
3. Restart both processors (`onScheduled` re-registers the tool with its new schema) and call
   `echo` again - the `tools/call` result now carries the response under `structuredContent` too,
   not just as a text block.

### If you forget step 2 (or the content isn't valid JSON)

The MCP SDK itself enforces, at the protocol layer, that a tool with a declared output schema
must return `structuredContent` - if you set an Output Schema on `McpToolRequest` but leave
Structured Content `false` on `McpToolResponse`, the MCP client sees an error
(`isError:true`, "Response missing structured content...") even though the NiFi flow behind it
completed successfully on both processors' `success` relationship. That gap - flow says OK, MCP
client says error, nothing visible in NiFi about why - is exactly the kind of thing that's easy to
miss, so `StandardMcpServerService` logs a **Bulletin** (`getLogger().warn(...)`, visible on the
controller service in the NiFi UI and in `nifi-app.log`) whenever this happens, and likewise for
a timeout or for `Structured Content=true` on content that isn't valid JSON. Still: NiFi itself
never learns that a *particular* MCP call failed after its FlowFile already succeeded - only that
*some* call to that tool did.

## Manual end-to-end smoke test

With the flow above running (bind `127.0.0.1:8979`, `/mcp` endpoint):

### Option A - MCP Inspector (recommended)

```sh
npx @modelcontextprotocol/inspector
```

Point it at `http://127.0.0.1:8979/mcp` with transport type "Streamable HTTP", connect, open the
Tools tab, select `echo`, call it with `{"text": "hi"}`, and confirm:

- The call returns `{"text":"hi"}` (or whatever the flow between the two processors produced) as
  the tool result, not an error.
- In the NiFi UI, `McpToolRequest`'s `success` relationship shows one FlowFile processed per call,
  and `McpToolResponse` shows one FlowFile processed on its `success` relationship for each.

### Option B - raw curl

Streamable HTTP needs an `initialize` handshake first, and the server hands back a session id
that every following request must repeat as a header. Capture it from the response headers:

```sh
# 1. Initialize - grab the Mcp-Session-Id response header.
curl -sD - http://127.0.0.1:8979/mcp \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"curl","version":"0"}}}' \
  | tee /tmp/mcp-init.out
SESSION_ID=$(grep -i '^mcp-session-id:' /tmp/mcp-init.out | tr -d '\r' | cut -d' ' -f2)

# 2. Required notification before any other call, per the MCP handshake.
curl -s http://127.0.0.1:8979/mcp \
  -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -H "Mcp-Session-Id: $SESSION_ID" \
  -d '{"jsonrpc":"2.0","method":"notifications/initialized"}'

# 3. Call the tool.
curl -s http://127.0.0.1:8979/mcp \
  -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -H "Mcp-Session-Id: $SESSION_ID" \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"echo","arguments":{"text":"hi"}}}'
```

The response to step 3 (whether returned as a single JSON body or as one `data:` line of an SSE
stream, depending on how the SDK's transport decides to answer that particular request) should
contain a `CallToolResult` with `"text":"hi"` and no `"isError":true`. If it times out instead,
check that `McpToolResponse` is actually running and connected downstream of `McpToolRequest`.

## Known limitations

- **Single-node by default.** `StandardMcpServerService` embeds both the MCP server and the
  request/response correlation bookkeeping (`McpInvocationRegistry`) in one JVM. On a multi-node
  NiFi cluster, only whichever node received a given `tools/call` can complete it - a client
  connecting to a different node has no way to reach the invocation. See "Optional cluster mode"
  below for the opt-in fix, and its own remaining limits.
- Tool names must be unique across every `McpToolRequest` sharing one `StandardMcpServerService` -
  registration fails `onScheduled` otherwise, by design (two processors silently fighting over one
  tool name is a flow bug, not a runtime condition to paper over).

## Optional cluster mode

`StandardMcpServerService`'s **Internal SSL Context Service** property closes the single-node gap
above for the case that actually causes it in practice: a connection between `McpToolRequest` and
`McpToolResponse` (or anywhere downstream) with a **Load Balance Strategy** other than "Do not
load balance", so the FlowFile carrying one invocation can finish its flow on a different cluster
node than the one that received the original `tools/call`.

**What it does.** Every invocation's FlowFile carries an `mcp.origin.node` attribute -
`McpToolRequest` stamps it with **This Node's Address** (defaults to `${hostname()}`) when it
emits the FlowFile. When `completeInvocation` finds nothing pending in this node's own
`McpInvocationRegistry`, it pushes the result directly to that origin node instead: a second Jetty
connector, opened only when Internal SSL Context Service is set, listens on **Internal Completion
Port** and requires a client certificate trusted by the same service's truststore for every
request. No shared cache, no polling - the origin node's `tools/call` handler just blocks on its
local future exactly as it always did, and the push completes that same future directly when it
arrives. Leaving the property unset keeps the service byte-for-byte identical to before this
existed: one Jetty connector, a single blocking `future.get(timeout)`.

**What it does not do.** It does not make the public MCP endpoint itself reachable from every node
- whichever node accepted the client's HTTP/SSE connection is still the only one that can write a
response onto it (the same constraint `HandleHttpRequest`/`HandleHttpResponse` have with their own
`HttpContextMap`). This only lets *other* nodes hand their result back to that node instead of the
call timing out.

**Wiring it up.**

1. Configure an **`SSLContextService`** (e.g. `StandardRestrictedSSLContextService`) on every node,
   pointed at the same keystore/truststore already securing this NiFi cluster's own inter-node
   traffic - that reuse is what restricts the internal endpoint to other cluster nodes rather than
   anyone who can reach the port.
2. On `StandardMcpServerService`, set **Internal SSL Context Service** to that service, and
   **Internal Completion Port** (default `8980`) to the same port number on every node - a node
   pushes to another node's address on this same port, so it can't differ node to node. Leave
   **This Node's Address** at its default (`${hostname()}`) unless the JVM's own hostname isn't
   what other nodes would use to reach it.
