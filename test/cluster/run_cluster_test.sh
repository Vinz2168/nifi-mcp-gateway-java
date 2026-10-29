#!/bin/bash
# End-to-end check of the flow gateway's cluster behavior against the 2-node cluster that
# setup_env.sh provisions. Two phases:
#
#   1. Supported setup (McpToolRequest -> McpToolResponse NOT load-balanced): tools/list and
#      tools/call sent directly to each node, with no initialize and no Mcp-Session-Id, must all
#      succeed - any node can accept any call. Nothing may reach McpToolResponse's failure.
#   2. Misconfiguration (same connection switched to ROUND_ROBIN): some FlowFiles land on the other
#      node, so those calls time out, the FlowFiles go to failure, and McpToolResponse's warning
#      names both the receiving node and the node the FlowFile reached.
#
# The connection is restored to DO_NOT_LOAD_BALANCE at the end. Exit code 0 only if both phases
# behave as described.
set -u

CERTS=/tmp/nifi-mcp-cluster-certs
# shellcheck disable=SC1091
source /tmp/nifi-mcp-cluster-ids.env

CURL() {
  curl -s --connect-to nifi-node1:8443:localhost:18453 \
    --cert "$CERTS/client.crt" --key "$CERTS/client.key" --cacert "$CERTS/ca.crt" "$@"
}

PASS=0
FAIL=0
check() {
  local description="$1" condition="$2"
  if [ "$condition" = "true" ]; then
    echo "  PASS $description"; PASS=$((PASS + 1))
  else
    echo "  FAIL $description"; FAIL=$((FAIL + 1))
  fi
}

mcp() {
  local port="$1" body="$2"
  curl -s --max-time 15 "http://localhost:$port/mcp" \
    -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
    -d "$body"
}

# Prints "ok" for a successful echo of the given text, otherwise the reason.
call_echo() {
  local port="$1" text="$2"
  mcp "$port" "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"echo\",\"arguments\":{\"text\":\"$text\"}}}" \
    | python3 -c "
import json,sys
text=sys.argv[1]
try:
    r=json.load(sys.stdin)['result']
    body=r['content'][0]['text']
    print('ok' if not r.get('isError') and text in body else 'error: '+body)
except Exception as e:
    print('unparseable: %s' % e)
" "$text"
}

failure_queued() {
  CURL "https://nifi-node1:8443/nifi-api/flow/connections/$FAILURE_CONN_ID/status" \
    | python3 -c "import json,sys;print(json.load(sys.stdin)['connectionStatus']['aggregateSnapshot']['flowFilesQueued'])"
}

set_processor_state() {
  local id="$1" state="$2"
  local ver
  ver=$(CURL "https://nifi-node1:8443/nifi-api/processors/$id" | python3 -c "import json,sys;print(json.load(sys.stdin)['revision']['version'])")
  CURL -X PUT -H "Content-Type: application/json" -d "{\"revision\":{\"version\":$ver},\"state\":\"$state\"}" \
    "https://nifi-node1:8443/nifi-api/processors/$id/run-status" -o /dev/null
}

set_load_balance() {
  local strategy="$1"
  set_processor_state "$REQ_ID" STOPPED
  set_processor_state "$RESP_ID" STOPPED
  sleep 3
  local ver
  ver=$(CURL "https://nifi-node1:8443/nifi-api/connections/$REQ_CONN_ID" | python3 -c "import json,sys;print(json.load(sys.stdin)['revision']['version'])")
  CURL -X PUT -H "Content-Type: application/json" \
    -d "{\"revision\":{\"version\":$ver},\"component\":{\"id\":\"$REQ_CONN_ID\",\"loadBalanceStrategy\":\"$strategy\"}}" \
    "https://nifi-node1:8443/nifi-api/connections/$REQ_CONN_ID" -o /dev/null -w "  connection -> $strategy: %{http_code}\n"
  set_processor_state "$REQ_ID" RUNNING
  set_processor_state "$RESP_ID" RUNNING
  sleep 3
}

echo "Phase 1: connection not load-balanced, calls sent straight to each node"
for port in 18979 18980; do
  LIST=$(mcp "$port" '{"jsonrpc":"2.0","id":1,"method":"tools/list"}')
  check "node on :$port lists the echo tool without a session" \
    "$(echo "$LIST" | python3 -c "import json,sys;print(str(any(t['name']=='echo' for t in json.load(sys.stdin)['result']['tools'])).lower())" 2>/dev/null || echo false)"
  for i in 1 2 3 4 5; do
    RESULT=$(call_echo "$port" "p1-$port-$i")
    check "tools/call #$i on :$port ($RESULT)" "$([ "$RESULT" = ok ] && echo true || echo false)"
  done
done
QUEUED=$(failure_queued)
check "no FlowFile reached McpToolResponse failure (queued: $QUEUED)" "$([ "$QUEUED" = 0 ] && echo true || echo false)"

echo "Phase 2: connection switched to ROUND_ROBIN (misconfiguration)"
set_load_balance ROUND_ROBIN
TIMEOUTS=0
for i in 1 2 3 4 5 6; do
  RESULT=$(call_echo 18979 "p2-$i")
  echo "  call #$i on node1: $RESULT"
  case "$RESULT" in
    *"did not respond"*) TIMEOUTS=$((TIMEOUTS + 1)) ;;
  esac
done
sleep 5
QUEUED=$(failure_queued)
check "some calls timed out after being load-balanced away ($TIMEOUTS of 6)" "$([ "$TIMEOUTS" -ge 1 ] && echo true || echo false)"
check "the stray FlowFiles were routed to failure (queued: $QUEUED)" "$([ "$QUEUED" -ge "$TIMEOUTS" ] && [ "$QUEUED" -ge 1 ] && echo true || echo false)"
WARNED=$(CURL "https://nifi-node1:8443/nifi-api/flow/bulletin-board?sourceId=$RESP_ID" | python3 -c "
import json,sys
msgs=[b['bulletin'].get('message','') for b in json.load(sys.stdin)['bulletinBoard']['bulletins']]
print(str(any('was received by node nifi-node1' in m and 'reached node nifi-node2' in m for m in msgs)).lower())
")
check "McpToolResponse warned that node1's call reached node2" "$WARNED"

echo "Restoring the connection to DO_NOT_LOAD_BALANCE"
set_load_balance DO_NOT_LOAD_BALANCE

echo
echo "Result: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
