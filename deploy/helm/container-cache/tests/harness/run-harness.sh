#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Hermetic behaviour test for the container-cache Hugging Face paths (#1182).
# Runs the proxy on the config the chart renders, in front of a fake origin
# that counts requests, and asserts how often the proxy reaches the origin.
# No cluster, no credentials, no GPU.
#
#   bash tests/harness/run-harness.sh
#
# PROXY_IMAGE  proxy image (default: the public stand-in built from ./Dockerfile)
# ORIGIN_IMAGE image that runs fake_origin.py (default: python:3.12-alpine)
#
# Requires docker, helm and python3 with PyYAML. Skips cleanly without docker.
set -euo pipefail
HARNESS_DIR="$(cd "$(dirname "$0")" && pwd)"
PROXY_IMAGE="${PROXY_IMAGE:-cc-harness-proxy}"
ORIGIN_IMAGE="${ORIGIN_IMAGE:-python:3.12-alpine}"

command -v docker >/dev/null 2>&1 || { echo "SKIP: docker not available"; exit 0; }
docker info >/dev/null 2>&1 || { echo "SKIP: docker daemon not reachable"; exit 0; }
command -v helm >/dev/null 2>&1 || { echo "FAIL: helm is required" >&2; exit 1; }
python3 -c 'import yaml' 2>/dev/null || { echo "FAIL: python3 PyYAML is required" >&2; exit 1; }

TMP="$(mktemp -d)"
NET="ccharness-$$"
ORIGIN="ccorigin-$$"
PROXY="ccproxy-$$"
cleanup() {
  docker rm -f "$PROXY" "$ORIGIN" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT
fail() {
  echo "FAIL: $*" >&2
  echo "--- proxy error log ---" >&2
  docker exec "$PROXY" tail -n 30 /var/log/nginx/error.log >&2 2>/dev/null || docker logs --tail 30 "$PROXY" >&2 2>&1 || true
  exit 1
}

if [ "$PROXY_IMAGE" = "cc-harness-proxy" ]; then
  docker build -q -t cc-harness-proxy "$HARNESS_DIR" >/dev/null
fi

echo "0. render the chart and create throwaway CAs"
python3 "$HARNESS_DIR/render_config.py" "$TMP/root" >/dev/null
ROOT="$TMP/root"
mkdir -p "$ROOT/etc/certs" "$TMP/origin"

# MITM signing CA the proxy mints client-facing leaves from (stands in for the
# chart's bundled intermediate when vault.enabled=false).
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=harness-leaf-ca" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -addext "subjectKeyIdentifier=hash" \
  -keyout "$ROOT/etc/certs/leaf-ca.key" -out "$ROOT/etc/certs/ssl-bundle.crt" >/dev/null 2>&1
chmod 644 "$ROOT/etc/certs/leaf-ca.key"

# Origin CA and a leaf for the Hugging Face names. The proxy verifies upstream
# TLS against this CA only, so a misdirected request cannot reach the internet.
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=harness-origin-ca" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign" \
  -keyout "$TMP/origin/ca.key" -out "$TMP/origin/ca.crt" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -subj "/CN=huggingface.co" \
  -keyout "$TMP/origin/leaf.key" -out "$TMP/origin/leaf.csr" >/dev/null 2>&1
printf 'subjectAltName=DNS:huggingface.co,DNS:*.hf.co\nextendedKeyUsage=serverAuth\n' > "$TMP/origin/ext.cnf"
openssl x509 -req -days 1 -in "$TMP/origin/leaf.csr" -CA "$TMP/origin/ca.crt" -CAkey "$TMP/origin/ca.key" \
  -CAcreateserial -extfile "$TMP/origin/ext.cnf" -out "$TMP/origin/leaf.crt" >/dev/null 2>&1
chmod 644 "$TMP/origin/leaf.key"

docker network create "$NET" >/dev/null
# Network aliases, not /etc/hosts: the config resolves upstreams with
# `resolver local=on`, which asks the nameserver in resolv.conf.
docker run -d --name "$ORIGIN" --network "$NET" \
  --network-alias huggingface.co --network-alias cdn-lfs.hf.co \
  -v "$HARNESS_DIR:/harness:ro" -v "$TMP/origin:/certs:ro" "$ORIGIN_IMAGE" \
  python3 /harness/fake_origin.py --port 443 --cert /certs/leaf.crt --key /certs/leaf.key >/dev/null
docker run -d --name "$PROXY" --network "$NET" \
  -v "$ROOT/etc/nginx/nginx.conf:/etc/nginx/nginx.conf:ro" \
  -v "$ROOT/etc/nginx/conf.d:/etc/nginx/conf.d:ro" \
  -v "$ROOT/etc/certs:/etc/certs:ro" \
  -v "$TMP/origin/ca.crt:/etc/ssl/certs/ca-certificates.crt:ro" \
  "$PROXY_IMAGE" >/dev/null

for _ in $(seq 1 50); do
  docker exec "$PROXY" curl -sf -o /dev/null http://127.0.0.1:13129/healthz 2>/dev/null && break
  sleep 0.3
done
docker exec "$PROXY" curl -sf -o /dev/null http://127.0.0.1:13129/healthz || fail "proxy did not come up"
for _ in $(seq 1 50); do
  docker exec "$PROXY" curl -sf -o /dev/null https://huggingface.co/__origin/counts 2>/dev/null && break
  sleep 0.3
done

# Client request through the proxy: host, path, extra curl args -> status code,
# or "no response" when curl never got an HTTP answer (timeout, reset, TLS).
through() {
  local host="$1" path="$2" code; shift 2
  if ! code="$(docker exec "$PROXY" curl -sS -o /dev/null -w '%{http_code}' --max-time 30 \
      --cacert /etc/certs/ssl-bundle.crt --resolve "$host:14128:127.0.0.1" "$@" \
      "https://$host:14128$path" 2>/dev/null)"; then
    code="no response"
  fi
  printf '%s' "$code"
}
# Direct call to the fake origin's control API (never counted).
origin() { docker exec "$PROXY" curl -fsS --max-time 10 -X "$1" "https://huggingface.co$2"; }
origin_set() { origin POST "$1" >/dev/null || fail "fake origin did not accept POST $1"; }
hits() { # host path -> how many times the origin served it
  local counts
  counts="$(origin GET /__origin/counts)" || return 1
  python3 -c 'import json,sys; print(json.loads(sys.argv[1])["by_path"].get(sys.argv[2], 0))' \
    "$counts" "$1 $2"
}
expect_code() { [ "$1" = "$2" ] || fail "$3: expected HTTP $2, got $1"; }
expect_hits() { # host path want why
  local got
  got="$(hits "$1" "$2")" || fail "$4: could not read the fake origin's request counters"
  [ "$got" = "$3" ] || fail "$4: origin served $1$2 $got time(s), expected $3"
  printf '   ok  %-42s origin hits = %s\n' "$4" "$got"
}

echo "1. a no-store 302 from huggingface.co is still cached"
P=/org/model/resolve/main/s1.bin
expect_code "$(through huggingface.co $P)" 302 "first resolve"
expect_code "$(through huggingface.co $P)" 302 "second resolve"
expect_hits huggingface.co $P 1 "repeat resolve served from cache"

echo "2. two differently signed CDN URLs for one object share a cache entry"
expect_code "$(through cdn-lfs.hf.co '/blobs/s2.bin?X-Amz-Expires=3600&X-Amz-Signature=aaaa')" 200 "first signed URL"
expect_code "$(through cdn-lfs.hf.co '/blobs/s2.bin?X-Amz-Expires=3600&X-Amz-Signature=bbbb')" 200 "second signed URL"
expect_hits cdn-lfs.hf.co /blobs/s2.bin 1 "signature not part of the cache key"

echo "3. a rotated token re-resolves, but the content stays a HIT"
P=/org/model/resolve/main/s3.bin
expect_code "$(through huggingface.co $P -H 'Authorization: Bearer token-one')" 302 "resolve, token one"
expect_code "$(through huggingface.co $P -H 'Authorization: Bearer token-two')" 302 "resolve, token two"
expect_hits huggingface.co $P 2 "redirects isolated per credential"
expect_code "$(through cdn-lfs.hf.co '/blobs/s3.bin?X-Amz-Signature=one' -H 'Authorization: Bearer token-one')" 200 "content, token one"
expect_code "$(through cdn-lfs.hf.co '/blobs/s3.bin?X-Amz-Signature=two' -H 'Authorization: Bearer token-two')" 200 "content, token two"
expect_hits cdn-lfs.hf.co /blobs/s3.bin 1 "content not fragmented by credential"

echo "4. concurrent cold requests for one object reach the origin once"
origin_set '/__origin/config?delay_ms=1500'
for i in 1 2 3 4 5 6 7 8; do
  through cdn-lfs.hf.co "/blobs/s4.bin?X-Amz-Signature=c$i" > "$TMP/s4.$i" &
done
wait
for i in 1 2 3 4 5 6 7 8; do expect_code "$(cat "$TMP/s4.$i")" 200 "concurrent request $i"; done
expect_hits cdn-lfs.hf.co /blobs/s4.bin 1 "proxy_cache_lock collapses the fill"
origin_set /__origin/reset

echo "5. a 429 is passed through but never cached"
P=/org/model/resolve/main/s5.bin
origin_set '/__origin/config?status=429'
expect_code "$(through huggingface.co $P)" 429 "rate-limited resolve"
expect_hits huggingface.co $P 1 "429 reached the client from the origin"
origin_set /__origin/reset
expect_code "$(through huggingface.co $P)" 302 "resolve after rate limit"
expect_hits huggingface.co $P 1 "next request went upstream, not to a cached 429"

echo "PASS: container-cache Hugging Face paths behave as configured"
