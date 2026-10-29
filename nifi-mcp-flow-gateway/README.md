# NiFi MCP Flow Gateway

Lets a NiFi flow *become* an MCP tool, instead of NiFi being driven by an MCP client from the
outside. This is a separate capability from [`../nifi-mcp-gateway-reporting-task`](../README.md)
(which embeds an MCP server that calls back into NiFi's own REST API to inspect/manage the flow)
- this module has no dependency on that one or its `NiFiApiClient`. The only thing shared is the
root `pom.xml`'s pinned dependency versions (mcp-core, Jetty 12/EE11, Jackson).

Three components, all in this one NAR:

- **`StandardMcpServerService`** (Controller Service) - embeds Jetty + an MCP server
  (`McpStatelessSyncServer`, Streamable HTTP without sessions) and the request/response
  correlation bookkeeping. One instance = one bind address/port = one MCP server. Works on a
  cluster as long as the response is handled on the same node (see "Clustering" below).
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

The endpoint is stateless: no `initialize` handshake and no `Mcp-Session-Id` are needed, every
request is a self-contained POST.

```sh
# List the tools.
curl -s http://127.0.0.1:8979/mcp \
  -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'

# Call the tool.
curl -s http://127.0.0.1:8979/mcp \
  -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"echo","arguments":{"text":"hi"}}}'
```

(Clients that do send `initialize` first, like the Inspector, work too - the server answers it,
it just doesn't keep any state from it.)

The response to `tools/call` should contain a `CallToolResult` with `"text":"hi"` and no `"isError":true`. If it times out instead,
check that `McpToolResponse` is actually running and connected downstream of `McpToolRequest`.

## Known limitations

- Tool names must be unique across every `McpToolRequest` sharing one `StandardMcpServerService` -
  registration fails `onScheduled` otherwise, by design (two processors silently fighting over one
  tool name is a flow bug, not a runtime condition to paper over).

## Clustering

**Any node can accept a call.** The MCP endpoint is stateless (the SDK's
`HttpServletStatelessServerTransport`): there is no session to keep, so every `tools/call` is an
independent HTTP POST. Put a load balancer in front of the nodes' MCP port without sticky sessions;
each node runs its own copy of `StandardMcpServerService` and its own `McpToolRequest`, so every
node serves the same tools.

**The response must be handled on the node that received the call.** The pending call and its open
HTTP connection live in that node's JVM, so the FlowFile must reach `McpToolResponse` on the same
node: keep every connection between `McpToolRequest` and `McpToolResponse` at Load Balance Strategy
"Do not load balance" (the default). This is the same constraint `HandleHttpRequest`/
`HandleHttpResponse` have with `StandardHttpContextMap`.

On a cluster `McpToolRequest` also writes `mcp.origin.node`: the receiving node's address as the
cluster knows it (`NodeTypeProvider#getCurrentNode`), so it travels with the FlowFile wherever it
goes. If a FlowFile reaches `McpToolResponse` with no matching pending call, it is routed to
`failure`. The warning says whether it landed on a node other than `mcp.origin.node`, or the call
simply timed out. The MCP client gets a timeout error once **Invocation Timeout** expires.
