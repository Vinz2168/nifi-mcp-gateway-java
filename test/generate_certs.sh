#!/bin/bash
# Generates a throwaway CA + server certificate (for NiFi's own HTTPS) + client certificate
# (the identity setup_env.sh's Reporting Task authenticates as) under /tmp/nifi-mcp-certs.
# Not committed anywhere and not meant for production - regenerate any time; setup_env.sh
# just needs the files to exist before it runs.
set -e

CERTDIR=/tmp/nifi-mcp-certs
PASS=changeit123
rm -rf "$CERTDIR" && mkdir -p "$CERTDIR" && cd "$CERTDIR"

# CA
openssl genrsa -out ca.key 4096 2>/dev/null
openssl req -x509 -new -nodes -key ca.key -sha256 -days 3650 \
  -subj "/CN=NiFi MCP Test CA" -out ca.crt 2>/dev/null

# Server cert for NiFi itself - SAN must match whatever host you connect to (localhost/127.0.0.1 here).
cat > server.ext <<EOF
subjectAltName = DNS:localhost, IP:127.0.0.1
extendedKeyUsage = serverAuth
EOF
openssl genrsa -out server.key 2048 2>/dev/null
openssl req -new -key server.key -subj "/CN=localhost" -out server.csr 2>/dev/null
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt -days 3650 -sha256 -extfile server.ext 2>/dev/null

# Client cert: the ReportingTask's own mTLS identity. Single CN attribute (no OU etc.) so the
# DN string NiFi computes from the certificate is unambiguous - see README "mTLS setup".
openssl genrsa -out client.key 2048 2>/dev/null
openssl req -new -key client.key -subj "/CN=nifi-mcp-gateway" -out client.csr 2>/dev/null
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out client.crt -days 3650 -sha256 -extfile <(echo "extendedKeyUsage = clientAuth") 2>/dev/null

# Package into PKCS12 keystores/truststores for NiFi's SSLContextService properties.
openssl pkcs12 -export -in server.crt -inkey server.key -certfile ca.crt \
  -name nifi-server -out server-keystore.p12 -passout pass:$PASS
openssl pkcs12 -export -in client.crt -inkey client.key -certfile ca.crt \
  -name nifi-mcp-gateway -out client-keystore.p12 -passout pass:$PASS
keytool -importcert -noprompt -alias ca -file ca.crt -keystore truststore.p12 -storetype PKCS12 -storepass $PASS

echo "Certificates generated under $CERTDIR"
echo "Client identity (used as INITIAL_ADMIN_IDENTITY / policy grants in setup_env.sh):"
openssl x509 -in client.crt -noout -subject
