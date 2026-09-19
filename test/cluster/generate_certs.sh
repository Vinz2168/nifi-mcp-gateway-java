#!/bin/bash
# Generates a throwaway CA + ONE DISTINCT server certificate PER NODE (CN=nifi-node1 /
# CN=nifi-node2) for the local 2-node test cluster, plus a client certificate for
# setup_env.sh's own mTLS calls into the cluster's REST API. Every node needs its own identity -
# NiFi cluster nodes proxy REST requests to each other internally using their own certificate as
# the proxying identity, and that only works if each node is distinguishable (a shared identity
# across nodes breaks "Authentication Proxy Server not trusted" checks, confirmed by actually
# running this). Modeled on ../generate_certs.sh (single-node reporting-task tests); not
# committed anywhere, not for production, regenerate any time.
set -e

CERTDIR=/tmp/nifi-mcp-cluster-certs
PASS=changeit123
rm -rf "$CERTDIR" && mkdir -p "$CERTDIR" && cd "$CERTDIR"

# CA
openssl genrsa -out ca.key 4096 2>/dev/null
openssl req -x509 -new -nodes -key ca.key -sha256 -days 3650 \
  -subj "/CN=NiFi MCP Cluster Test CA" -out ca.crt 2>/dev/null

make_server_cert() {
  local node="$1"
  cat > "$node.ext" <<EOF
subjectAltName = DNS:$node, DNS:localhost, IP:127.0.0.1
extendedKeyUsage = serverAuth, clientAuth
EOF
  openssl genrsa -out "$node.key" 2048 2>/dev/null
  openssl req -new -key "$node.key" -subj "/CN=$node" -out "$node.csr" 2>/dev/null
  openssl x509 -req -in "$node.csr" -CA ca.crt -CAkey ca.key -CAcreateserial \
    -out "$node.crt" -days 3650 -sha256 -extfile "$node.ext" 2>/dev/null
  openssl pkcs12 -export -in "$node.crt" -inkey "$node.key" -certfile ca.crt \
    -name "$node" -out "$node-keystore.p12" -passout pass:$PASS
}

make_server_cert nifi-node1
make_server_cert nifi-node2

# Client cert: setup_env.sh's own mTLS identity for REST API calls against either node.
openssl genrsa -out client.key 2048 2>/dev/null
openssl req -new -key client.key -subj "/CN=nifi-mcp-cluster-test" -out client.csr 2>/dev/null
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out client.crt -days 3650 -sha256 -extfile <(echo "extendedKeyUsage = clientAuth") 2>/dev/null
openssl pkcs12 -export -in client.crt -inkey client.key -certfile ca.crt \
  -name nifi-mcp-cluster-test -out client-keystore.p12 -passout pass:$PASS

keytool -importcert -noprompt -alias ca -file ca.crt -keystore truststore.p12 -storetype PKCS12 -storepass $PASS

echo "Certificates generated under $CERTDIR"
echo "Node identities (need the /proxy policy granted - see setup_env.sh):"
openssl x509 -in nifi-node1.crt -noout -subject
openssl x509 -in nifi-node2.crt -noout -subject
echo "Client identity (used as INITIAL_ADMIN_IDENTITY):"
openssl x509 -in client.crt -noout -subject
