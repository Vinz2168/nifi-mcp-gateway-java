#!/bin/bash
# Brings up the 2-node NiFi cluster (docker-compose.yml) and wires an echo tool:
# McpToolRequest -> McpToolResponse over a connection that is NOT load-balanced (the supported
# setup, see nifi-mcp-flow-gateway/README.md "Clustering"), with McpToolResponse's failure routed
# to a funnel so run_cluster_test.sh can count unmatched responses. Component ids are written to
# /tmp/nifi-mcp-cluster-ids.env for run_cluster_test.sh. Idempotent-ish: safe to re-run after
# `docker compose down -v` and rebuilding the NAR; NOT safe to re-run against an
# already-provisioned cluster (component ids below are fixed to keep this script simple -
# `docker compose down -v` first).
#
# Prerequisites: ../../nifi-mcp-flow-gateway-nar/target/*.nar built, and copied into
# /tmp/nifi-mcp-cluster-extensions (this script does the copy). generate_certs.sh must have been
# run first (or this script runs it).
set -e

CERTS=/tmp/nifi-mcp-cluster-certs
EXT=/tmp/nifi-mcp-cluster-extensions
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ ! -d "$CERTS" ]; then
  bash "$SCRIPT_DIR/generate_certs.sh"
fi

mkdir -p "$EXT"
rm -f "$EXT"/*.nar
NAR=$(find "$SCRIPT_DIR/../../nifi-mcp-flow-gateway-nar/target" -maxdepth 1 -name '*.nar' | head -1)
if [ -z "$NAR" ]; then
  echo "No NAR found - run: mvn -pl nifi-mcp-flow-gateway-nar -am package -DskipTests" >&2
  exit 1
fi
cp "$NAR" "$EXT/"
echo "Staged $(basename "$NAR")"

cd "$SCRIPT_DIR"
docker compose down -v >/dev/null 2>&1 || true
docker compose up -d

echo "Waiting for both nodes to finish booting..."
for i in $(seq 1 60); do
  s1=$(docker inspect nifi-mcp-cluster-node1 --format '{{.State.Status}}' 2>/dev/null || echo missing)
  s2=$(docker inspect nifi-mcp-cluster-node2 --format '{{.State.Status}}' 2>/dev/null || echo missing)
  n1=$(docker logs nifi-mcp-cluster-node1 2>&1 | grep -c "Started Application in" || true)
  n2=$(docker logs nifi-mcp-cluster-node2 2>&1 | grep -c "Started Application in" || true)
  if [ "$n1" -ge 1 ] && [ "$n2" -ge 1 ]; then echo "Both nodes started."; break; fi
  if [ "$s1" != "running" ] || [ "$s2" != "running" ]; then
    echo "A node exited early (node1=$s1 node2=$s2) - check: docker logs nifi-mcp-cluster-node1 / node2" >&2
    exit 1
  fi
  sleep 5
done
sleep 10

CURL() {
  curl -s --connect-to nifi-node1:8443:localhost:18453 \
    --cert "$CERTS/client.crt" --key "$CERTS/client.key" --cacert "$CERTS/ca.crt" "$@"
}

echo "Waiting for cluster election..."
for i in $(seq 1 20); do
  CONNECTED=$(CURL "https://nifi-node1:8443/nifi-api/controller/cluster" | python3 -c "
import json,sys
try:
    d=json.load(sys.stdin)
    print(sum(1 for n in d['cluster']['nodes'] if n['status']=='CONNECTED'))
except Exception:
    print(0)
")
  if [ "$CONNECTED" = "2" ]; then echo "Both nodes CONNECTED."; break; fi
  sleep 5
done

USER_ID=$(CURL "https://nifi-node1:8443/nifi-api/tenants/users" | python3 -c "
import json,sys
users=json.load(sys.stdin)['users']
print([u['id'] for u in users if u['component']['identity']=='CN=nifi-mcp-cluster-test'][0])
")
ROOT_PG=$(CURL "https://nifi-node1:8443/nifi-api/flow/process-groups/root" | python3 -c "import json,sys;print(json.load(sys.stdin)['processGroupFlow']['id'])")
echo "USER_ID=$USER_ID ROOT_PG=$ROOT_PG"

grant() {
  local resource="$1" action="$2"
  CURL -X POST -H "Content-Type: application/json" \
    -d "{\"revision\":{\"version\":0},\"component\":{\"resource\":\"$resource\",\"action\":\"$action\",\"users\":[{\"id\":\"$USER_ID\"}],\"userGroups\":[]}}" \
    "https://nifi-node1:8443/nifi-api/policies" -o /dev/null -w "  %{http_code} $resource [$action]\n"
}
grant "/process-groups/$ROOT_PG" read
grant "/process-groups/$ROOT_PG" write
grant "/data/process-groups/$ROOT_PG" read
grant "/data/process-groups/$ROOT_PG" write
grant "/provenance" read

echo "Creating StandardMcpServerService..."
MCP_SERVICE_ID=$(CURL -X POST -H "Content-Type: application/json" \
  -d "{\"revision\":{\"version\":0},\"component\":{\"type\":\"io.vlombardo.nifi.mcp.flowgateway.StandardMcpServerService\",\"bundle\":{\"group\":\"io.vlombardo.nifi.mcp\",\"artifact\":\"nifi-mcp-flow-gateway-nar\",\"version\":\"0.1.0-SNAPSHOT\"},\"name\":\"mcp-server-service\",\"properties\":{\"mcp-bind-address\":\"0.0.0.0\",\"mcp-http-port\":\"8979\",\"invocation-timeout-millis\":\"5000\"}}}" \
  "https://nifi-node1:8443/nifi-api/process-groups/$ROOT_PG/controller-services" | python3 -c "import json,sys;print(json.load(sys.stdin)['id'])")

enable() {
  local id="$1"
  local ver=$(CURL "https://nifi-node1:8443/nifi-api/controller-services/$id" | python3 -c "import json,sys;print(json.load(sys.stdin)['revision']['version'])")
  CURL -X PUT -H "Content-Type: application/json" -d "{\"revision\":{\"version\":$ver},\"state\":\"ENABLED\"}" \
    "https://nifi-node1:8443/nifi-api/controller-services/$id/run-status" -o /dev/null -w "  enable $id: %{http_code}\n"
}
enable "$MCP_SERVICE_ID"; sleep 2

echo "Creating McpToolRequest (tool: echo)..."
REQ_ID=$(CURL -X POST -H "Content-Type: application/json" \
  -d "{\"revision\":{\"version\":0},\"component\":{\"type\":\"io.vlombardo.nifi.mcp.flowgateway.McpToolRequest\",\"bundle\":{\"group\":\"io.vlombardo.nifi.mcp\",\"artifact\":\"nifi-mcp-flow-gateway-nar\",\"version\":\"0.1.0-SNAPSHOT\"},\"name\":\"echo-request\",\"position\":{\"x\":0,\"y\":0},\"config\":{\"properties\":{\"mcp-server-service\":\"$MCP_SERVICE_ID\",\"tool-name\":\"echo\",\"tool-description\":\"Echoes the text argument back unchanged.\",\"input-schema\":\"{\\\"type\\\":\\\"object\\\",\\\"properties\\\":{\\\"text\\\":{\\\"type\\\":\\\"string\\\"}},\\\"required\\\":[\\\"text\\\"]}\",\"poll-timeout-millis\":\"1000\"},\"schedulingPeriod\":\"1 sec\"}}}" \
  "https://nifi-node1:8443/nifi-api/process-groups/$ROOT_PG/processors" | python3 -c "import json,sys;print(json.load(sys.stdin)['id'])")

echo "Creating McpToolResponse..."
RESP_ID=$(CURL -X POST -H "Content-Type: application/json" \
  -d "{\"revision\":{\"version\":0},\"component\":{\"type\":\"io.vlombardo.nifi.mcp.flowgateway.McpToolResponse\",\"bundle\":{\"group\":\"io.vlombardo.nifi.mcp\",\"artifact\":\"nifi-mcp-flow-gateway-nar\",\"version\":\"0.1.0-SNAPSHOT\"},\"name\":\"echo-response\",\"position\":{\"x\":400,\"y\":0},\"config\":{\"properties\":{\"mcp-server-service\":\"$MCP_SERVICE_ID\"},\"autoTerminatedRelationships\":[\"success\"]}}}" \
  "https://nifi-node1:8443/nifi-api/process-groups/$ROOT_PG/processors" | python3 -c "import json,sys;print(json.load(sys.stdin)['id'])")

connect() {
  local src="$1" srcType="$2" dst="$3" dstType="$4" rel="$5"
  CURL -X POST -H "Content-Type: application/json" \
    -d "{\"revision\":{\"version\":0},\"component\":{\"source\":{\"id\":\"$src\",\"groupId\":\"$ROOT_PG\",\"type\":\"$srcType\"},\"destination\":{\"id\":\"$dst\",\"groupId\":\"$ROOT_PG\",\"type\":\"$dstType\"},\"selectedRelationships\":[$rel],\"loadBalanceStrategy\":\"DO_NOT_LOAD_BALANCE\"}}" \
    "https://nifi-node1:8443/nifi-api/process-groups/$ROOT_PG/connections" | python3 -c "import json,sys;print(json.load(sys.stdin)['id'])"
}

echo "Connecting echo-request(success) -> echo-response, not load-balanced..."
REQ_CONN_ID=$(connect "$REQ_ID" PROCESSOR "$RESP_ID" PROCESSOR '"success"')

echo "Connecting echo-response(failure) -> funnel..."
FUNNEL_ID=$(CURL -X POST -H "Content-Type: application/json" \
  -d '{"revision":{"version":0},"component":{"position":{"x":800,"y":0}}}' \
  "https://nifi-node1:8443/nifi-api/process-groups/$ROOT_PG/funnels" | python3 -c "import json,sys;print(json.load(sys.stdin)['id'])")
FAILURE_CONN_ID=$(connect "$RESP_ID" PROCESSOR "$FUNNEL_ID" FUNNEL '"failure"')

cat > /tmp/nifi-mcp-cluster-ids.env <<IDS
ROOT_PG=$ROOT_PG
REQ_ID=$REQ_ID
RESP_ID=$RESP_ID
REQ_CONN_ID=$REQ_CONN_ID
FAILURE_CONN_ID=$FAILURE_CONN_ID
IDS

start() {
  local id="$1"
  local ver=$(CURL "https://nifi-node1:8443/nifi-api/processors/$id" | python3 -c "import json,sys;print(json.load(sys.stdin)['revision']['version'])")
  CURL -X PUT -H "Content-Type: application/json" -d "{\"revision\":{\"version\":$ver},\"component\":{\"id\":\"$id\",\"state\":\"RUNNING\"}}" \
    "https://nifi-node1:8443/nifi-api/processors/$id" -o /dev/null -w "  start $id: %{http_code}\n"
}
start "$REQ_ID"
start "$RESP_ID"

cat <<EOF

Environment ready.
  MCP endpoints (stateless, no session): http://localhost:18979/mcp (node1), http://localhost:18980/mcp (node2)
  REST API: https://localhost:18453/nifi-api (node1) / https://localhost:18454/nifi-api (node2)
  mTLS identity: $CERTS/client.{crt,key}, CA $CERTS/ca.crt

Next: bash run_cluster_test.sh
EOF
