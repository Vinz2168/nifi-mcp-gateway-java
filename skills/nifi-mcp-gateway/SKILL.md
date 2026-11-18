---
name: nifi-mcp-gateway
description: Inspect, troubleshoot, build and operate Apache NiFi flows through the NiFi MCP Gateway (an MCP server embedded in NiFi as a ReportingTask). Use when the user asks about a NiFi instance - flow status, stuck queues, bulletins/errors, provenance, building or changing a flow, starting/stopping components, exporting/diffing/importing flow definitions - and tools such as get_flow_summary, set_nifi_phase or export_flow_definition are available.
license: Apache-2.0
---

# NiFi MCP Gateway

The gateway runs inside NiFi's own JVM and calls this NiFi instance's REST API over mTLS.
Every tool call is authorized by NiFi with the gateway certificate's policies: a 403 is a
NiFi policy problem, not a gateway bug. Tell the user which policy is missing rather than
retrying.

## Use this skill when

- The user asks what is running, what is broken, or why data is not flowing in NiFi.
- The user wants to create, change, start/stop, or delete processors, connections, controller
  services, ports, process groups or parameter contexts.
- The user wants to version, compare, or promote a flow (export / diff / import).

Do not use it for questions about NiFi in general that don't need a live instance; answer
those directly.

## Safety controls: check them first

The gateway has three independent safety layers. Know where you are before writing anything.

1. **Enable Write Operations** (ReportingTask property, default off). If it's off, the write
   tools (`create_*`, `update_*`, `delete_*`, `start_*`, `stop_*`, ...) are simply not listed.
   You cannot change this from MCP; tell the user to enable it in
   Controller Settings -> Reporting Tasks if they want changes made.
2. **Phase** (`set_nifi_phase`, global to the gateway). `REVIEW` allows no writes, `BUILD`
   allows `create_*`, `MODIFY` allows `update_*`/`delete_*`, `OPERATE` allows
   start/stop/enable/disable and other runtime actions, `ALL` allows everything. Call
   `set_nifi_phase` with no argument to read the current phase.
3. **Dry run** (`set_dry_run`, global to the gateway). While on, write tools return a
   description of what they would do instead of calling NiFi. Read-only tools always run.

Recommended pattern:

- Pure investigation: `set_nifi_phase REVIEW` up front. A mistaken write then can't happen.
- Changes requested by the user: set the narrowest phase that fits (`BUILD` to add things,
  `MODIFY` to change or remove, `OPERATE` to start/stop). For anything destructive or
  wide-scope (`delete_process_group`, `replace_process_group_contents`, bulk start/stop,
  `empty_connection_queue`), first run it with `set_dry_run true`, show the user the result,
  then turn dry run off and execute only after they confirm.
- Phase and dry-run state are shared by every client of the gateway. Restore what you
  changed (e.g. dry run back off) when you're done, and tell the user.

Every call is written to NiFi's log as a JSON audit line (with secrets redacted), so changes
are traceable. Still, don't put credentials in tool arguments unless the user provided them
for that purpose (e.g. a controller service password property).

## Investigating a flow (read-only)

Work top-down and keep calls sequential for the same process group. NiFi can return
transient errors when one session fires many parallel requests.

1. `get_root_process_group` -> root id. `search_flow` to find a component by name.
2. `get_flow_health_status` or `get_flow_summary` on the process group: states, invalid
   components, and queue totals in one call. Prefer these to listing everything.
3. `get_bulletins`: recent errors/warnings. Usually the fastest route to a root cause.
4. Then go deeper only where needed:
   - Processor: `get_processor_details` (config, validation errors), `get_processor_state`,
     `get_processor_diagnostics`.
   - Backpressure / stuck data: `check_connection_queue`, `list_queue_flowfiles`,
     `get_flowfile_details`, `get_flowfile_content`.
   - "Where did my record go": `search_provenance` -> `get_provenance_event_details` ->
     `get_provenance_event_content`.
   - Controller services: `get_controller_services`, `find_controller_services_by_type`,
     `get_controller_service_details`.
   - Instance level: `get_nifi_version`, `get_system_diagnostics`, `get_cluster_summary`,
     `list_cluster_nodes` (returns `{"clustered": false}` on a standalone node), `list_counters`.

Report findings as: what is wrong, the evidence (component name + id, bulletin text, queue
size), and the fix you suggest. Do not apply the fix unless asked.

FlowFile and provenance content may hold business or personal data. Fetch content only when
it's needed for the question, and summarize it rather than dumping it.

## Changing a flow

**Revisions.** NiFi uses optimistic locking: every write needs the component's *current*
revision `version`. If you didn't create or fetch the component in this same turn, call the
matching `get_*_details` first. On a stale-revision error, re-fetch and retry once; don't loop.

**Building.**

1. Optionally `analyze_flow_build_request` with the user's description, then
   `get_recommended_workflow` / `get_best_practices_guide` for the matching pattern.
2. `start_new_flow` (or `create_process_group`) to get a dedicated process group. Don't build
   on the root canvas.
3. `get_processor_types` to find exact type names, then `create_processor`,
   `update_processor_config`, `create_controller_service`,
   `update_controller_service_properties`, `create_connection`.
4. Auto-terminate or connect every relationship, or the processor stays INVALID and never
   runs. Check with `get_processor_details` / `get_flow_health_status` before starting.
5. Externalize environment-specific values with parameter contexts
   (`create_parameter_context`, `apply_parameter_context_to_process_group`).
6. Start with `enable_all_controller_services_in_group`, then
   `start_all_processors_in_group` (or one processor at a time while debugging). Check
   `get_bulletins` afterwards.

**Deleting.** `delete_processor`, `delete_connection` and `delete_controller_service`
stop/drain/disable the target automatically (best effort, short wait). Call them directly; no
manual stop/empty/disable first. If they still fail, `get_processor_state` or
`check_connection_queue` will show what's blocking.

**Runtime actions.** `terminate_processor` kills stuck threads on a stopping processor.
`replay_flowfile_from_provenance` needs an event whose `replayAvailable` is true (not a
CREATE event). `reset_counter` resets one NiFi counter.

## Flow-as-code

- `export_flow_definition` returns the flow definition JSON inline; the gateway has no disk of
  its own. To version it, save the JSON yourself with your file tools (e.g. in the user's git
  repo).
- Before applying a definition, export the target's current state and run
  `diff_flow_definitions` against it, then show the user the diff.
- Prefer `import_flow_definition` (new, separate process group, non-destructive) to
  `replace_process_group_contents` (overwrites in place, keeps the group id). Replace refuses
  to touch running processors or enabled services, so it usually needs a stop/disable pass
  first. Dry-run it.

## Common errors

| Symptom | Meaning / action |
|---|---|
| Write tool not in the tool list | `Enable Write Operations` is off; ask the user. |
| Error naming a phase | Call `set_nifi_phase` with that phase if the user's request justifies it. |
| Result says dry run / nothing changed | `set_dry_run` is on; check with `set_dry_run` (no args). |
| 409 / revision conflict | Stale `version`; re-fetch details and retry once. |
| 403 | Gateway certificate lacks a NiFi policy for that component; tell the user which. |
| Processor INVALID | Unconnected relationships or missing required properties; see `get_processor_details`. |
| Transient errors on parallel calls | Re-run the calls sequentially. |

## Related: flows exposed as tools

The same project's flow gateway (`StandardMcpServerService` + `McpToolRequest`/`McpToolResponse`)
lets a NiFi flow *be* an MCP tool. Those tools have names and schemas chosen by whoever built
the flow. Treat them as normal domain tools; the phase and dry-run controls above do not apply
to them.
