#!/usr/bin/env python3
"""
End-to-end functional test for every MCP tool exposed by the NiFi MCP Gateway
ReportingTask, run against a real NiFi 2.9.0 instance with genuine mTLS auth.

Builds real NiFi entities (process group, processors, connection, controller
service, ports, parameter contexts, queued flowfiles, provenance events) as it
goes, so read tools have real data and write tools have real targets.

Usage: python3 test_all_tools.py
"""
import json
import re
import sys
import time
import requests

BASE = "http://localhost:8977/mcp"
HEADERS = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}

session_id = None
_id_counter = 0
results = []  # (tool_name, status, detail)


def g(obj, *keys, default=None):
    """Safe nested get: g(x, 'a', 'b') ~= x.get('a',{}).get('b'), tolerant of non-dict at any step."""
    cur = obj
    for k in keys:
        if isinstance(cur, dict):
            cur = cur.get(k)
        else:
            return default
    return default if cur is None else cur


def _next_id():
    global _id_counter
    _id_counter += 1
    return _id_counter


def rpc(method, params=None):
    global session_id
    headers = dict(HEADERS)
    if session_id:
        headers["Mcp-Session-Id"] = session_id
    body = {"jsonrpc": "2.0", "id": _next_id(), "method": method}
    if params is not None:
        body["params"] = params
    resp = requests.post(BASE, headers=headers, data=json.dumps(body), timeout=30)
    if "Mcp-Session-Id" in resp.headers:
        session_id = resp.headers["Mcp-Session-Id"]
    text = resp.text
    m = re.search(r"^data: (.*)$", text, re.MULTILINE)
    payload = m.group(1) if m else text
    return json.loads(payload) if payload.strip() else {}


def call(tool_name, arguments=None, expect_error=False, note=""):
    """Call a tool, record PASS/FAIL, and return the parsed content (dict/list) or raw text (or None)."""
    try:
        resp = rpc("tools/call", {"name": tool_name, "arguments": arguments or {}})
        if "error" in resp:
            status = "FAIL"
            detail = f"JSON-RPC error: {resp['error']}"
            results.append((tool_name, status, detail))
            print(f"[{status}] {tool_name}: {detail}")
            return None
        result = resp["result"]
        is_error = result.get("isError", False)
        text = result["content"][0]["text"] if result.get("content") else ""
        if expect_error:
            status = "PASS" if is_error else "FAIL(expected error)"
        else:
            status = "FAIL" if is_error else "PASS"
        detail = (text[:200] + "...") if len(text) > 200 else text
        if note:
            detail = f"[{note}] {detail}"
        results.append((tool_name, status, detail))
        print(f"[{status}] {tool_name}: {detail[:160]}")
        if is_error:
            return None
        try:
            return json.loads(text)
        except (json.JSONDecodeError, TypeError):
            return text
    except Exception as e:
        results.append((tool_name, "ERROR", str(e)))
        print(f"[ERROR] {tool_name}: {e}")
        return None


def skip(tool_name, reason):
    results.append((tool_name, "SKIP", reason))
    print(f"[SKIP] {tool_name}: {reason}")


def find_by_name(items, name):
    for item in items or []:
        if g(item, "component", "name") == name:
            return item
    return None


def main():
    print("=== initialize ===")
    init = rpc("initialize", {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "test-all-tools", "version": "1.0"},
    })
    print(json.dumps(init.get("result", init), indent=2)[:300])
    rpc("notifications/initialized")

    # ===== Tools with no NiFi state dependency =====
    call("get_nifi_version")
    root_pg = call("get_root_process_group")
    root_id = g(root_pg, "processGroupFlow", "id")
    call("get_processor_types")
    call("list_parameter_contexts")
    call("get_controller_services")
    call("get_bulletins")
    call("search_flow", {"query": "test"})
    call("get_best_practices_guide")
    call("get_recommended_workflow", {"user_request": "Load CSV files into PostgreSQL"})
    call("analyze_flow_build_request", {"user_request": "Stream Kafka to S3"})
    call("get_system_diagnostics")
    call("get_cluster_summary")
    call("list_cluster_nodes")
    call("list_counters")

    if not root_id:
        print("FATAL: could not get root process group id, aborting")
        print_summary()
        sys.exit(1)

    # create_process_group isn't otherwise exercised (start_new_flow below covers the
    # recommended path) - test it standalone against root, then clean up immediately.
    standalone_pg = call("create_process_group", {"parent_id": root_id, "name": "DirectCreateProcessGroupTest"})
    standalone_pg_id = g(standalone_pg, "id")
    if standalone_pg_id:
        v = g(standalone_pg, "revision", "version", default=0)
        call("delete_process_group", {"pg_id": standalone_pg_id, "version": v}, note="standalone create_process_group cleanup")

    # ===== Process group =====
    flow_result = call("start_new_flow", {"flow_name": "MCP Tool Test Flow"})
    pg_id = g(flow_result, "process_group", "id")
    if not pg_id:
        pg_result = call("create_process_group", {"parent_id": root_id, "name": "MCP Tool Test Flow (fallback)"})
        pg_id = g(pg_result, "id")
    print(f"--- using process group {pg_id} ---")
    if not pg_id:
        print("FATAL: could not create a process group, aborting")
        print_summary()
        sys.exit(1)

    def pg_entity():
        """Look up the test PG's own entity (id/revision/component) via the parent's flow listing."""
        parent = call("get_root_process_group") if root_id else None
        # get_root_process_group only lists root's direct children in some NiFi versions' summary view;
        # for the general case, look it up via get_flow_summary's sibling call to list_processors' parent
        # is not available, so fetch through the flow endpoint directly for this PG's own children view,
        # then read the *breadcrumb* for this PG's own revision/permissions.
        detail = call("get_flow_summary", {"process_group_id": pg_id})
        return detail

    call("get_flow_summary", {"process_group_id": pg_id})
    call("get_flow_health_status", {"pg_id": pg_id})

    # update_process_group_name needs the PG's own current revision, which start_new_flow's
    # result already carries (creating it is itself a write, so it isn't version 0 anymore).
    pg_version = g(flow_result, "process_group", "revision", "version", default=0)
    renamed_pg = call("update_process_group_name", {"pg_id": pg_id, "version": pg_version, "name": "MCP Tool Test Flow (renamed)"})
    pg_version = g(renamed_pg, "revision", "version", default=pg_version)

    # ===== Processors: GenerateFlowFile -> LogAttribute, so flowfiles can queue =====
    gen = call("create_processor", {
        "process_group_id": pg_id,
        "processor_type": "org.apache.nifi.processors.standard.GenerateFlowFile",
        "name": "GenTestData", "position_x": 0, "position_y": 0,
    })
    gen_id = g(gen, "id")
    log_proc = call("create_processor", {
        "process_group_id": pg_id,
        "processor_type": "org.apache.nifi.processors.standard.LogAttribute",
        "name": "LogTestData", "position_x": 400, "position_y": 0,
    })
    log_id = g(log_proc, "id")

    # LogAttribute's "success" relationship must be auto-terminated (it's the last step here,
    # nothing downstream) or the processor stays INVALID and never actually runs - which would
    # silently starve search_provenance/replay_flowfile_from_provenance of any downstream event
    # to work with. Do this via a second update_processor_config call (get_processor_details
    # first, since we need its current revision - both already-tested tools).
    if log_id:
        log_now = call("get_processor_details", {"processor_id": log_id})
        log_config = dict(g(log_now, "component", default={}))
        log_config["config"] = dict(log_config.get("config", {}))
        log_config["config"]["autoTerminatedRelationships"] = ["success"]
        call("update_processor_config", {
            "processor_id": log_id, "version": g(log_now, "revision", "version", default=0), "config": log_config,
        })

    call("list_processors", {"process_group_id": pg_id})
    if gen_id:
        call("get_processor_details", {"processor_id": gen_id})
        call("get_processor_state", {"processor_id": gen_id})
        call("get_processor_diagnostics", {"processor_id": gen_id})

    # Configure GenerateFlowFile: frequent scheduling and a non-zero File Size, so it queues
    # fast AND produces flowfiles with actual content (NiFi refuses to serve
    # flowfile/provenance content for the default 0-byte output - confirmed via raw REST,
    # not a gateway bug, but a non-zero size lets get_flowfile_content/
    # get_provenance_event_content be exercised as a real success path instead).
    if gen_id:
        gen_now = call("get_processor_details", {"processor_id": gen_id})
        gen_version = g(gen_now, "revision", "version", default=0)
        config = dict(g(gen_now, "component", default={}))
        config["config"] = dict(config.get("config", {}))
        config["config"]["schedulingPeriod"] = "500 ms"
        properties = dict(config["config"].get("properties") or {})
        properties["File Size"] = "64 B"
        config["config"]["properties"] = properties
        call("update_processor_config", {"processor_id": gen_id, "version": gen_version, "config": config})

    # ===== Connection (queues between Gen and Log, Log left stopped so flowfiles pile up) =====
    conn_id = None
    if gen_id and log_id:
        conn = call("create_connection", {
            "process_group_id": pg_id, "source_id": gen_id, "source_type": "PROCESSOR",
            "destination_id": log_id, "destination_type": "PROCESSOR", "relationships": "success",
        })
        conn_id = g(conn, "id")
        call("list_connections", {"process_group_id": pg_id})
        if conn_id:
            call("get_connection_details", {"connection_id": conn_id})
            call("check_connection_queue", {"connection_id": conn_id})
    else:
        for t in ("create_connection", "list_connections", "get_connection_details", "check_connection_queue"):
            skip(t, "GenerateFlowFile/LogAttribute processor creation failed")

    # ===== Controller service =====
    svc = call("create_controller_service", {
        "process_group_id": pg_id,
        "service_type": "org.apache.nifi.json.JsonRecordSetWriter",
        "name": "TestJsonWriter",
    })
    svc_id = g(svc, "id")
    if svc_id:
        call("get_controller_service_details", {"service_id": svc_id})
        call("find_controller_services_by_type", {"process_group_id": pg_id, "service_type": "org.apache.nifi.json.JsonRecordSetWriter"})
        svc_now = call("get_controller_service_details", {"service_id": svc_id})
        v = g(svc_now, "revision", "version", default=0)
        call("update_controller_service_properties", {
            "service_id": svc_id, "version": v,
            "properties": {"Schema Write Strategy": "full-schema-attribute"},
        })
        svc_now = call("get_controller_service_details", {"service_id": svc_id})
        v = g(svc_now, "revision", "version", default=0)
        call("enable_controller_service", {"service_id": svc_id, "version": v})
        time.sleep(1)
        call("enable_all_controller_services_in_group", {"pg_id": pg_id})
        time.sleep(1)
        svc_now = call("get_controller_service_details", {"service_id": svc_id})
        v = g(svc_now, "revision", "version", default=0)
        call("disable_controller_service", {"service_id": svc_id, "version": v})
    else:
        for t in ("get_controller_service_details", "find_controller_services_by_type",
                  "update_controller_service_properties", "enable_controller_service",
                  "enable_all_controller_services_in_group", "disable_controller_service"):
            skip(t, "create_controller_service failed")

    # ===== Ports =====
    ip = call("create_input_port", {"pg_id": pg_id, "name": "TestInPort"})
    ip_id = g(ip, "id")
    op = call("create_output_port", {"pg_id": pg_id, "name": "TestOutPort"})
    op_id = g(op, "id")
    input_ports = call("list_input_ports", {"process_group_id": pg_id})
    output_ports = call("list_output_ports", {"process_group_id": pg_id})

    # A brand-new port has no connection yet, so NiFi correctly refuses to start it
    # ("Port has no incoming/outgoing connection") - expect_error=True documents that
    # this is the tool correctly surfacing a real NiFi validation rule, not a bug.
    if ip_id:
        v = g(ip, "revision", "version", default=0)
        r = call("update_input_port", {"port_id": ip_id, "version": v, "name": "TestInPort (renamed)"})
        v = g(r, "revision", "version", default=v)
        call("start_input_port", {"port_id": ip_id, "version": v}, expect_error=True,
             note="expected: disconnected port cannot start")
        call("stop_input_port", {"port_id": ip_id, "version": v}, note="port never started")
    else:
        for t in ("update_input_port", "start_input_port", "stop_input_port"):
            skip(t, "create_input_port failed")

    if op_id:
        v = g(op, "revision", "version", default=0)
        r = call("update_output_port", {"port_id": op_id, "version": v, "name": "TestOutPort (renamed)"})
        v = g(r, "revision", "version", default=v)
        call("start_output_port", {"port_id": op_id, "version": v}, expect_error=True,
             note="expected: disconnected port cannot start")
        call("stop_output_port", {"port_id": op_id, "version": v}, note="port never started")
    else:
        for t in ("update_output_port", "start_output_port", "stop_output_port"):
            skip(t, "create_output_port failed")

    # ===== Parameter contexts =====
    pc = call("create_parameter_context", {
        "name": "TestParamContext",
        "description": "created by test_all_tools.py",
        "parameters": json.dumps([{"name": "greeting", "value": "hello", "sensitive": False}]),
    })
    pc_id = g(pc, "id")
    if pc_id:
        call("get_parameter_context_details", {"context_id": pc_id})
        pc_now = call("get_parameter_context_details", {"context_id": pc_id})
        v = g(pc_now, "revision", "version", default=0)
        call("update_parameter_context", {
            "context_id": pc_id, "version": v,
            "parameters": json.dumps([{"name": "greeting", "value": "hi", "sensitive": False}]),
        })
    else:
        for t in ("get_parameter_context_details", "update_parameter_context"):
            skip(t, "create_parameter_context failed")

    # apply_parameter_context_to_process_group needs the PG's own current revision.
    if pc_id:
        applied_pg = call("apply_parameter_context_to_process_group", {"pg_id": pg_id, "pg_version": pg_version, "context_id": pc_id})
        pg_version = g(applied_pg, "revision", "version", default=pg_version)
    else:
        skip("apply_parameter_context_to_process_group", "create_parameter_context failed")

    # A second, unapplied context, purely to test delete_parameter_context cleanly.
    pc2 = call("create_parameter_context", {"name": "TestParamContextToDelete"})
    pc2_id = g(pc2, "id")

    # ===== Start the flow, let flowfiles queue, generate provenance =====
    if gen_id:
        gen_now = call("get_processor_details", {"processor_id": gen_id})
        v = g(gen_now, "revision", "version", default=0)
        call("start_processor", {"processor_id": gen_id, "version": v})
        print("--- letting GenerateFlowFile run for a few seconds to build up queue + provenance ---")
        time.sleep(6)
        gen_now = call("get_processor_details", {"processor_id": gen_id})
        v = g(gen_now, "revision", "version", default=v + 1)
        call("stop_processor", {"processor_id": gen_id, "version": v})
        time.sleep(1)
    else:
        for t in ("start_processor", "stop_processor"):
            skip(t, "GenerateFlowFile processor creation failed")

    # ===== FlowFile queue tools =====
    ff_uuid = None
    if conn_id:
        listing = call("list_queue_flowfiles", {"connection_id": conn_id, "max_results": 10})
        flowfiles = g(listing, "flowfiles", default=[])
        if flowfiles:
            ff_uuid = g(flowfiles[0], "uuid")
    else:
        skip("list_queue_flowfiles", "no connection created")

    if ff_uuid:
        call("get_flowfile_details", {"connection_id": conn_id, "flowfile_uuid": ff_uuid})
        call("get_flowfile_content", {"connection_id": conn_id, "flowfile_uuid": ff_uuid, "max_bytes": 1024})
    else:
        skip("get_flowfile_details", "no flowfile uuid available from list_queue_flowfiles")
        skip("get_flowfile_content", "no flowfile uuid available from list_queue_flowfiles")

    # Now drain the queue through LogAttribute (auto-terminated success => DROP events whose
    # sourceConnectionIdentifier is our still-existing connection, which is what makes
    # replayAvailable true - a CREATE event straight from GenerateFlowFile never has a source
    # connection at all, and can never be replayed, confirmed against a real NiFi instance).
    if log_id:
        log_now = call("get_processor_details", {"processor_id": log_id})
        v = g(log_now, "revision", "version", default=0)
        call("start_processor", {"processor_id": log_id, "version": v}, note="drain queue for provenance/replay")
        time.sleep(3)
        log_now = call("get_processor_details", {"processor_id": log_id})
        v = g(log_now, "revision", "version", default=v + 1)
        call("stop_processor", {"processor_id": log_id, "version": v})

    # ===== Provenance =====
    event_id = None
    if log_id:
        prov = call("search_provenance", {"component_id": log_id, "max_results": 10})
        events = g(prov, "events", default=[])
        if events:
            event_id = g(events[0], "eventId", default=g(events[0], "id"))
    else:
        skip("search_provenance", "LogAttribute processor creation failed")

    if event_id is not None:
        details = call("get_provenance_event_details", {"event_id": str(event_id)})
        call("get_provenance_event_content", {"event_id": str(event_id), "direction": "output", "max_bytes": 1024})
        if g(details, "provenanceEvent", "replayAvailable"):
            call("replay_flowfile_from_provenance", {"event_id": str(event_id)})
        else:
            skip("replay_flowfile_from_provenance", "event not marked replayAvailable")
    else:
        skip("get_provenance_event_details", "no provenance event id found via search_provenance")
        skip("get_provenance_event_content", "no provenance event id found via search_provenance")
        skip("replay_flowfile_from_provenance", "no provenance event id found via search_provenance")

    # Placed after the queue/provenance inspection above (not before): these bulk-start
    # everything in the group, including LogAttribute, which would otherwise drain the queue
    # before list_queue_flowfiles/get_flowfile_content get a chance to see it.
    call("start_all_processors_in_group", {"pg_id": pg_id})
    time.sleep(1)
    call("stop_all_processors_in_group", {"pg_id": pg_id})

    # ===== Counters =====
    # A stock flow has no counters at all - org.apache.nifi.processors.standard.UpdateCounter
    # is the standard way to get NiFi to register one, so build a small Gen->UpdateCounter pair
    # just for this.
    counter_gen = call("create_processor", {
        "process_group_id": pg_id,
        "processor_type": "org.apache.nifi.processors.standard.GenerateFlowFile",
        "name": "CounterFeederGen", "position_x": 800, "position_y": 0,
    }, note="feeder for reset_counter test")
    counter_gen_id = g(counter_gen, "id")
    counter_proc = call("create_processor", {
        "process_group_id": pg_id,
        "processor_type": "org.apache.nifi.processors.standard.UpdateCounter",
        "name": "TestCounterUpdater", "position_x": 1100, "position_y": 0,
    }, note="registers a real counter for reset_counter test")
    counter_proc_id = g(counter_proc, "id")

    counter_id = None
    if counter_gen_id and counter_proc_id:
        cn = call("get_processor_details", {"processor_id": counter_proc_id})
        v = g(cn, "revision", "version", default=0)
        cfg = dict(g(cn, "component", default={}))
        cfg["config"] = dict(cfg.get("config", {}))
        cfg["config"]["properties"] = {"Counter Name": "TestCounter", "Delta": "1"}
        cfg["config"]["autoTerminatedRelationships"] = ["success", "failure"]
        call("update_processor_config", {"processor_id": counter_proc_id, "version": v, "config": cfg})
        call("create_connection", {
            "process_group_id": pg_id, "source_id": counter_gen_id, "source_type": "PROCESSOR",
            "destination_id": counter_proc_id, "destination_type": "PROCESSOR", "relationships": "success",
        }, note="feeds the counter updater")

        for pid in (counter_gen_id, counter_proc_id):
            pn = call("get_processor_details", {"processor_id": pid})
            call("start_processor", {"processor_id": pid, "version": g(pn, "revision", "version", default=0)},
                 note="run counter test flow")
        time.sleep(3)
        for pid in (counter_gen_id, counter_proc_id):
            pn = call("get_processor_details", {"processor_id": pid})
            call("stop_processor", {"processor_id": pid, "version": g(pn, "revision", "version", default=0)})

        counters = call("list_counters")
        counter_list = g(counters, "counters", "aggregateSnapshot", "counters", default=[])
        matching = [c for c in counter_list if g(c, "context", default="").startswith("TestCounterUpdater")]
        counter_id = g(matching[0], "id") if matching else (g(counter_list[0], "id") if counter_list else None)
    else:
        call("list_counters")

    if counter_id:
        call("reset_counter", {"counter_id": counter_id})
    else:
        skip("reset_counter", "no counters registered in this flow")

    # ===== terminate_processor (on the already-stopped generator) =====
    if gen_id:
        gen_now = call("get_processor_details", {"processor_id": gen_id})
        v = g(gen_now, "revision", "version", default=0)
        call("terminate_processor", {"processor_id": gen_id, "version": v})
    else:
        skip("terminate_processor", "GenerateFlowFile processor creation failed")

    # ===== Cleanup =====
    if conn_id:
        call("empty_connection_queue", {"connection_id": conn_id})
        time.sleep(1)
        conn_now = call("get_connection_details", {"connection_id": conn_id})
        v = g(conn_now, "revision", "version", default=0)
        call("delete_connection", {"connection_id": conn_id, "version": v})
    else:
        for t in ("empty_connection_queue", "delete_connection"):
            skip(t, "no connection created")

    for pid, label in ((gen_id, "generator"), (log_id, "log processor")):
        if pid:
            p_now = call("get_processor_details", {"processor_id": pid})
            v = g(p_now, "revision", "version", default=0)
            call("delete_processor", {"processor_id": pid, "version": v})
        else:
            skip(f"delete_processor ({label})", "processor creation failed")

    # Clean up the counter-test feeder flow (its own connection first, then both processors).
    if counter_gen_id and counter_proc_id:
        conns_now = call("list_connections", {"process_group_id": pg_id}, note="find counter feeder connection")
        counter_conn = next((c for c in g(conns_now, "connections", default=[])
                              if g(c, "component", "source", "id") == counter_gen_id), None)
        if counter_conn:
            call("delete_connection", {"connection_id": g(counter_conn, "id"), "version": g(counter_conn, "revision", "version", default=0)},
                 note="counter feeder connection cleanup")
    for pid in (counter_gen_id, counter_proc_id):
        if pid:
            p_now = call("get_processor_details", {"processor_id": pid})
            call("delete_processor", {"processor_id": pid, "version": g(p_now, "revision", "version", default=0)},
                 note="counter test processor cleanup")

    if svc_id:
        svc_now = call("get_controller_service_details", {"service_id": svc_id})
        v = g(svc_now, "revision", "version", default=0)
        call("delete_controller_service", {"service_id": svc_id, "version": v})
    else:
        skip("delete_controller_service", "create_controller_service failed")

    if ip_id:
        ports_now = call("list_input_ports", {"process_group_id": pg_id})
        port = find_by_name(g(ports_now, "inputPorts", default=[]), "TestInPort (renamed)")
        v = g(port, "revision", "version", default=0)
        call("delete_input_port", {"port_id": ip_id, "version": v})
    else:
        skip("delete_input_port", "create_input_port failed")

    if op_id:
        ports_now = call("list_output_ports", {"process_group_id": pg_id})
        port = find_by_name(g(ports_now, "outputPorts", default=[]), "TestOutPort (renamed)")
        v = g(port, "revision", "version", default=0)
        call("delete_output_port", {"port_id": op_id, "version": v})
    else:
        skip("delete_output_port", "create_output_port failed")

    if pc2_id:
        pc2_now = call("get_parameter_context_details", {"context_id": pc2_id})
        v = g(pc2_now, "revision", "version", default=0)
        call("delete_parameter_context", {"context_id": pc2_id, "version": v})
    else:
        skip("delete_parameter_context", "create_parameter_context (second) failed")

    call("get_flow_summary", {"process_group_id": pg_id})  # sanity read before delete
    call("delete_process_group", {"pg_id": pg_id, "version": pg_version})

    print_summary()


def print_summary():
    print("\n\n===================== SUMMARY =====================")
    passed = [r for r in results if r[1] == "PASS"]
    failed = [r for r in results if r[1].startswith("FAIL") or r[1] == "ERROR"]
    skipped = [r for r in results if r[1] == "SKIP"]
    print(f"PASS: {len(passed)}  FAIL/ERROR: {len(failed)}  SKIP: {len(skipped)}  TOTAL CALLS: {len(results)}")
    print("\n--- FAIL/ERROR details ---")
    for name, status, detail in failed:
        print(f"  {name}: {status}: {detail}")
    print("\n--- SKIPPED ---")
    for name, status, detail in skipped:
        print(f"  {name}: {detail}")

    tested_names = {r[0].split(" (")[0] for r in results}
    print(f"\nDistinct tool names exercised: {len(tested_names)}")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        import traceback
        traceback.print_exc()
        results.append(("<script>", "ERROR", f"aborted: {e}"))
        print_summary()
