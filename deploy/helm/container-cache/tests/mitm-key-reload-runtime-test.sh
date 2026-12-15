#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Regression test for files/lua/lua-gen-key.lua. Runs it with lua-ssl.lua in
# OpenResty, mints a leaf cert for a name, reloads nginx (SIGHUP, as the vault
# agent does after rendering certs), and asserts that handshakes for the same
# name still succeed and the MITM key did not change.
#
#   bash tests/mitm-key-reload-runtime-test.sh
#
# Requires docker, openssl and curl. Skips cleanly when docker is unavailable.
set -euo pipefail
CHART_DIR="$(cd "$(dirname "$0")/.." && pwd)/deploy"
IMAGE="${OPENRESTY_IMAGE:-openresty/openresty:alpine}"
PORT=18192
NAME=registry.example.test

command -v docker >/dev/null 2>&1 || { echo "SKIP: docker not available"; exit 0; }
docker info >/dev/null 2>&1 || { echo "SKIP: docker daemon not reachable"; exit 0; }

TMP="$(mktemp -d)"
CONT="ccmitm-$$"
cleanup() { docker rm -f "$CONT" >/dev/null 2>&1 || true; rm -rf "$TMP"; }
trap cleanup EXIT
fail() { echo "FAIL: $*" >&2; docker logs "$CONT" 2>&1 | tail -20 >&2 || true; exit 1; }

mkdir -p "$TMP/lua" "$TMP/certs"
cp "$CHART_DIR/files/lua/lua-gen-key.lua" "$CHART_DIR/files/lua/lua-ssl.lua" "$TMP/lua/"

# Test signing CA standing in for the Vault intermediate.
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=test-leaf-ca" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -addext "subjectKeyIdentifier=hash" \
  -keyout "$TMP/certs/leaf-ca.key" -out "$TMP/certs/ssl-bundle.crt" >/dev/null 2>&1
chmod 644 "$TMP/certs/leaf-ca.key"

cat > "$TMP/nginx.conf" <<NGINX
worker_processes 2;
events {}
error_log /dev/stderr info;
http {
  lua_shared_dict certs_crt 4m;
  lua_shared_dict certs_crl 4m;
  lua_shared_dict certs_key 1m;
  init_by_lua_file /etc/lua/lua-gen-key.lua;
  access_log off;
  server {
    listen $PORT ssl;
    ssl_certificate /etc/certs/ssl-bundle.crt;
    ssl_certificate_key /etc/certs/leaf-ca.key;
    ssl_certificate_by_lua_file /etc/lua/lua-ssl.lua;
    location / { return 200 "ok\n"; }
  }
}
NGINX

docker run --rm -d --name "$CONT" --network host \
  -v "$TMP/nginx.conf:/usr/local/openresty/nginx/conf/nginx.conf:ro" \
  -v "$TMP/lua:/etc/lua:ro" -v "$TMP/certs:/etc/certs:ro" "$IMAGE" >/dev/null

hit() {
  curl -sS --max-time 5 --noproxy '*' --cacert "$TMP/certs/ssl-bundle.crt" \
    --resolve "$NAME:$PORT:127.0.0.1" "https://$NAME:$PORT/"
}
# SHA-256 of the public key in the leaf cert served for $NAME.
leaf_key() {
  openssl s_client -connect "127.0.0.1:$PORT" -servername "$NAME" </dev/null 2>/dev/null \
    | openssl x509 -pubkey -noout | openssl sha256
}
for _ in $(seq 1 50); do hit >/dev/null 2>&1 && break; sleep 0.2; done
[ "$(hit)" = "ok" ] || fail "first handshake failed"
key_before="$(leaf_key)"
[ -n "$key_before" ] || fail "could not read the leaf public key"

docker kill -s HUP "$CONT" >/dev/null
# Prove the reload ran: nginx logs this at notice level when it takes SIGHUP.
for _ in $(seq 1 25); do
  docker logs "$CONT" 2>&1 | grep -q "reconfiguring" && break
  sleep 0.2
done
docker logs "$CONT" 2>&1 | grep -q "reconfiguring" || fail "nginx did not reload"
sleep 1
for i in 1 2 3 4; do
  [ "$(hit 2>/dev/null)" = "ok" ] || fail "handshake $i after reload failed"
done
docker logs "$CONT" 2>&1 | grep -q "SSL_use_PrivateKey" && fail "SSL_use_PrivateKey error logged after reload"
[ "$(leaf_key)" = "$key_before" ] || fail "MITM key changed across reload"
echo "PASS: handshakes succeed and the key is kept across an nginx reload"
