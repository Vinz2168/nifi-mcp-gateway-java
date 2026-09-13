#!/bin/bash
# Recreates the whole test environment from scratch: fresh NiFi 2.9.0 container with real
# mTLS (AUTH=tls), grants the client cert's identity the policies it needs, configures and
# starts the McpGatewayReportingTask. Idempotent: safe to re-run after rebuilding the NAR.
set -e

CERTS=/tmp/nifi-mcp-certs
EXT=/tmp/nifi-mcp-test-extensions

docker rm -f nifi-mcp-test >/dev/null 2>&1 || true

docker run -d --name nifi-mcp-test \
  -p 18444:8443 -p 8977:8977 \
  -e AUTH=tls \
  -e KEYSTORE_PATH=/opt/certs/server-keystore.p12 -e KEYSTORE_TYPE=PKCS12 -e KEYSTORE_PASSWORD=changeit123 \
  -e TRUSTSTORE_PATH=/opt/certs/truststore.p12 -e TRUSTSTORE_TYPE=PKCS12 -e TRUSTSTORE_PASSWORD=changeit123 \
  -e INITIAL_ADMIN_IDENTITY="CN=nifi-mcp-gateway" \
  -e NIFI_WEB_HTTPS_HOST=localhost -e NIFI_WEB_HTTPS_PORT=8443 \
  -v "$CERTS":/opt/certs:ro \
  -v "$EXT":/opt/nifi/nifi-current/nar_extensions \
  apache/nifi:2.9.0 >/dev/null

echo "Waiting for NiFi to boot..."
until docker logs nifi-mcp-test 2>&1 | grep -q "Started Application in"; do sleep 3; done
echo "NiFi booted."

CURL() {
  docker run --rm --network container:nifi-mcp-test \
    -v "$CERTS":/certs:ro \
    curlimages/curl:latest -s \
    --cert /certs/client.crt --key /certs/client.key --cacert /certs/ca.crt "$@"
}

ROOT_PG=$(CURL "https://127.0.0.1:8443/nifi-api/flow/process-groups/root" | python3 -c "import json,sys;print(json.load(sys.stdin)['processGroupFlow']['id'])")
USER_ID=$(CURL "https://127.0.0.1:8443/nifi-api/tenants/users" | python3 -c "import json,sys;print(json.load(sys.stdin)['users'][0]['id'])")
echo "ROOT_PG=$ROOT_PG USER_ID=$USER_ID"

grant() {
  local resource="$1" action="$2"
  CURL -X POST -H "Content-Type: application/json" \
    -d "{\"revision\":{\"version\":0},\"component\":{\"resource\":\"$resource\",\"action\":\"$action\",\"users\":[{\"id\":\"$USER_ID\"}],\"userGroups\":[]}}" \
    "https://127.0.0.1:8443/nifi-api/policies" -o /dev/null -w "  %{http_code} $resource [$action]\n"
}

echo "Granting policies..."
grant "/process-groups/$ROOT_PG" read
grant "/process-groups/$ROOT_PG" write
grant "/data/process-groups/$ROOT_PG" read
grant "/data/process-groups/$ROOT_PG" write
grant "/provenance" read
grant "/provenance-data/process-groups/$ROOT_PG" read
grant "/counters" read
grant "/counters" write
grant "/system" read

echo "Creating SSL context service..."
SVC_JSON=$(CURL -X POST -H "Content-Type: application/json" \
  -d '{"revision":{"version":0},"component":{"type":"org.apache.nifi.ssl.StandardRestrictedSSLContextService","bundle":{"group":"org.apache.nifi","artifact":"nifi-ssl-context-service-nar","version":"2.9.0"},"name":"mcp-gateway-mtls"}}' \
  "https://127.0.0.1:8443/nifi-api/controller/controller-services")
SVC_ID=$(echo "$SVC_JSON" | python3 -c "import json,sys;print(json.load(sys.stdin)['id'])")
echo "SVC_ID=$SVC_ID"

CURL -X PUT -H "Content-Type: application/json" \
  -d "{\"revision\":{\"version\":1},\"component\":{\"id\":\"$SVC_ID\",\"properties\":{\"Keystore Filename\":\"/opt/certs/client-keystore.p12\",\"Keystore Password\":\"changeit123\",\"Keystore Type\":\"PKCS12\",\"Truststore Filename\":\"/opt/certs/truststore.p12\",\"Truststore Password\":\"changeit123\",\"Truststore Type\":\"PKCS12\"}}}" \
  "https://127.0.0.1:8443/nifi-api/controller-services/$SVC_ID" | python3 -c "import json,sys;d=json.load(sys.stdin);print('  ssl svc validation:',d['component']['validationStatus'])"

CURL -X PUT -H "Content-Type: application/json" \
  -d '{"revision":{"version":2},"state":"ENABLED"}' \
  "https://127.0.0.1:8443/nifi-api/controller-services/$SVC_ID/run-status" -o /dev/null
sleep 2

echo "Creating reporting task..."
RT_JSON=$(CURL -X POST -H "Content-Type: application/json" \
  -d '{"revision":{"version":0},"component":{"type":"io.vlombardo.nifi.mcp.gateway.McpGatewayReportingTask","bundle":{"group":"io.vlombardo.nifi.mcp","artifact":"nifi-mcp-gateway-nar","version":"0.1.0-SNAPSHOT"},"name":"mcp-gateway-test"}}' \
  "https://127.0.0.1:8443/nifi-api/controller/reporting-tasks")
RT_ID=$(echo "$RT_JSON" | python3 -c "import json,sys;print(json.load(sys.stdin)['id'])")
echo "RT_ID=$RT_ID"

CURL -X PUT -H "Content-Type: application/json" \
  -d "{\"revision\":{\"version\":1},\"component\":{\"id\":\"$RT_ID\",\"properties\":{\"ssl-context-service\":\"$SVC_ID\",\"mcp-bind-address\":\"0.0.0.0\",\"enable-write-operations\":\"true\",\"nifi-api-base-url\":\"https://127.0.0.1:8443/nifi-api\"}}}" \
  "https://127.0.0.1:8443/nifi-api/reporting-tasks/$RT_ID" | python3 -c "import json,sys;d=json.load(sys.stdin);print('  rt validation:',d['component']['validationStatus'],d['component'].get('validationErrors'))"

CURL -X PUT -H "Content-Type: application/json" \
  -d '{"revision":{"version":2},"state":"RUNNING"}' \
  "https://127.0.0.1:8443/nifi-api/reporting-tasks/$RT_ID/run-status" | python3 -c "import json,sys;d=json.load(sys.stdin);print('  rt state:',d.get('component',{}).get('state'))"

sleep 3
echo "--- gateway startup log line ---"
docker logs nifi-mcp-test 2>&1 | grep "NiFi MCP Gateway listening" | tail -1
echo "Environment ready."
