#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Behavioural test for files/lua/lua-access.lua and the S3 cache key in
# files/proxy-cache.conf. Runs the real access hook inside OpenResty, with the
# cache-key lines copied from proxy-cache.conf, in front of a mock S3 origin
# that serves one private and one public object.
#
# The property under test: the shared S3 cache never serves an object to a
# request the origin would refuse. In particular, a request without a
# signature must not be served a private object that an earlier presigned
# request stored, and a request the origin rejects for any reason other than
# 403 must not be served from the cache either.
#
#   bash tests/s3-access-runtime-test.sh
#
# Requires docker. Skips cleanly when docker is unavailable. The OpenResty test
# image has no lua-resty-http, so a minimal HTTP/1.0 client stands in for it;
# the access decisions under test are all in lua-access.lua. The stand-in
# marks its requests, so the mock origin can count the access checks it gets
# per path; PORT_STATS reports the count.
set -euo pipefail
CHART_DIR="$(cd "$(dirname "$0")/.." && pwd)/deploy"
LUA_SRC="$CHART_DIR/files/lua/lua-access.lua"
S3_CONF="$CHART_DIR/files/proxy-cache.conf"
NUCLEUS_CONF="$CHART_DIR/files/proxy-nucleus-cache.conf"
NGINX_CONF="$CHART_DIR/files/nginx.conf"
IMAGE="${OPENRESTY_IMAGE:-openresty/openresty:alpine}"
PORT_PROXY=18194
PORT_LFT=18195
PORT_STATS=18196

command -v docker >/dev/null 2>&1 || { echo "SKIP: docker not available"; exit 0; }
docker info >/dev/null 2>&1 || { echo "SKIP: docker daemon not reachable"; exit 0; }
[ -f "$LUA_SRC" ] || { echo "FAIL: $LUA_SRC missing" >&2; exit 1; }

TMP="$(mktemp -d)"
CONT="ccs3access-$$"
cleanup() {
  docker rm -f "$CONT" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT
fail() { echo "FAIL: $*" >&2; docker logs "$CONT" 2>&1 | tail -20 >&2 || true; exit 1; }

# The scope default and the key, exactly as proxy-cache.conf states them.
# shellcheck disable=SC2016 # literal nginx variables
key_lines="$(grep -E '^[[:space:]]*(set \$cache_auth_scope |proxy_cache_key s3\|\$cache_auth_scope|proxy_(cache_bypass|no_cache) \$disable_cache)' "$S3_CONF" || true)"
[ "$(printf '%s\n' "$key_lines" | grep -c .)" -eq 4 ] \
  || fail "proxy-cache.conf must set \$cache_auth_scope, lead its S3 cache key with s3| and it, and gate the cache on \$disable_cache"
# The Nucleus LFT location shares the proxy_s3 zone. Its key and cache
# gates, and the map they use, exactly as the chart states them.
# shellcheck disable=SC2016 # literal nginx text
lft_lines="$(awk '/location \/omni\/lft/{f=1} f&&/^        }/{exit} f' "$NUCLEUS_CONF" \
  | grep -E '^[[:space:]]*proxy_(cache_key|cache_bypass|no_cache) ' || true)"
[ -n "$lft_lines" ] || fail "no LFT cache key found in proxy-nucleus-cache.conf"
# shellcheck disable=SC2016 # literal nginx text
unsafe_map="$(awk '/map .*\$cache_key_unsafe/{f=1} f{print} f&&/^        }/{exit}' "$NGINX_CONF")"

mkdir -p "$TMP/lua/resty"
cp "$LUA_SRC" "$TMP/lua/lua-access.lua"

cat > "$TMP/lua/resty/http.lua" <<'LUA'
-- Minimal stand-in for lua-resty-http: plain HTTP/1.0, status and headers.
local _M = {}
local mt = { __index = _M }
function _M.new() return setmetatable({}, mt) end
function _M.request_uri(_, url, opts)
  local host, port, path = url:match("^http://([^/:]+):?(%d*)(.*)$")
  if not host then return nil, "unsupported url " .. url end
  local sock = ngx.socket.tcp()
  local ok, err = sock:connect(host, tonumber(port) or 80)
  if not ok then return nil, err end
  -- Like lua-resty-http, send the caller's Host header when it gives one.
  local host_header = host
  for k, v in pairs(opts.headers or {}) do
    if string.lower(k) == "host" then host_header = type(v) == "table" and v[1] or v end
  end
  -- X-Auth-Check lets the mock origin count access checks.
  local lines = { (opts.method or "GET") .. " " .. path .. " HTTP/1.0", "Host: " .. host_header, "X-Auth-Check: 1" }
  for k, v in pairs(opts.headers or {}) do
    local lk = string.lower(k)
    if lk ~= "host" and lk ~= "connection" then
      -- Repeated headers are sent as they came, one line per value.
      for _, one in ipairs(type(v) == "table" and v or { v }) do
        lines[#lines + 1] = k .. ": " .. one
      end
    end
  end
  sock:send(table.concat(lines, "\r\n") .. "\r\n\r\n")
  local status_line = sock:receive("*l")
  local headers = {}
  while true do
    local l = sock:receive("*l")
    if not l or l == "" then break end
    local k, v = l:match("^([^:]+):%s*(.*)$")
    if k then headers[k] = v end
  end
  sock:close()
  return { status = tonumber(status_line and status_line:match(" (%d%d%d)")), headers = headers }
end
return _M
LUA

cat > "$TMP/nginx.conf" <<NGINX
worker_processes 1;
events {}
error_log /dev/stderr warn;
http {
  lua_package_path "/etc/lua/?.lua;;";
  lua_shared_dict head_request_cache 1m;
  lua_shared_dict presigned_url_cache 1m;
  lua_shared_dict lock_by_request_uri_table 1m;
  lua_shared_dict checks 1m;
  proxy_cache_path /tmp/cache levels=1:2 keys_zone=proxy_s3:10m use_temp_path=off;
  access_log off;

  # Mock S3. /private.bin needs a good signature or Authorization header;
  # a signature without X-Amz-Date is malformed (400); /public.bin is open.
  server {
    listen 80;
    location / {
      content_by_lua_block {
        if ngx.var.http_x_auth_check then ngx.shared.checks:incr(ngx.var.uri, 1, 0) end
        local args = ngx.req.get_uri_args()
        local sig = args["X-Amz-Signature"]
        if ngx.var.host == "127.0.0.2" then
          -- A second bucket owned by someone else: it accepts its own
          -- signature for any path.
          if sig == "attacker" then ngx.print("ATTACKER") return end
          return ngx.exit(403)
        end
        if ngx.var.uri == "/public.bin" then ngx.print("PUBLIC") return end
        if ngx.var.uri == "/ssec.bin" then
          -- An SSE-C object: the presigned URL alone is not enough, the
          -- customer key header must be sent too.
          if sig ~= "good" or not args["X-Amz-Date"] then return ngx.exit(403) end
          if ngx.var.http_x_amz_server_side_encryption_customer_key ~= "k1" then
            return ngx.exit(400)
          end
          local md5 = ngx.var.http_x_amz_server_side_encryption_customer_key_md5
          if md5 and md5 ~= "m1" then return ngx.exit(400) end
          ngx.print("SSEC")
          return
        end
        if ngx.var.uri == "/signed-header.bin" then
          -- The presigned URL signs X-Custom, so it must be sent unchanged.
          if sig ~= "good" or not args["X-Amz-Date"] then return ngx.exit(403) end
          if ngx.var.http_x_custom ~= "v1" then return ngx.exit(403) end
          ngx.print("SIGNEDHDR")
          return
        end
        if ngx.var.uri == "/ranged.bin" then
          -- A large object fetched in range chunks through one presigned URL.
          if sig ~= "good" or not args["X-Amz-Date"] then return ngx.exit(403) end
          ngx.print("RANGED-OBJECT")
          return
        end
        if ngx.var.uri == "/ptoken.bin" then
          -- A presigned URL made with temporary credentials: the session
          -- token header must be sent too.
          if sig ~= "good" or not args["X-Amz-Date"] then return ngx.exit(403) end
          if ngx.var.http_x_amz_security_token ~= "t1" then return ngx.exit(403) end
          ngx.print("PTOKEN")
          return
        end
        if ngx.var.uri == "/owner.bin" then
          -- A presigned URL that signs only host. S3 still refuses a wrong
          -- expected bucket owner (403) and an SSE header on a read (400).
          if sig ~= "good" or not args["X-Amz-Date"] then return ngx.exit(403) end
          local owner = ngx.var.http_x_amz_expected_bucket_owner
          if owner and owner ~= "111122223333" then return ngx.exit(403) end
          if ngx.var.http_x_amz_server_side_encryption then return ngx.exit(400) end
          ngx.print("OWNER")
          return
        end
        if ngx.var.uri == "/hostsig.bin" then
          -- The signature covers the Host header the client sent, port included.
          if sig ~= "good" or not args["X-Amz-Date"] then return ngx.exit(403) end
          if (ngx.var.http_host or ""):match(":8443$") then return ngx.exit(403) end
          ngx.print("HOSTSIG")
          return
        end
        if ngx.var.uri == "/dup.bin" then
          -- Accepts x-amz-test sent once, refuses it sent twice.
          if sig ~= "good" or not args["X-Amz-Date"] then return ngx.exit(403) end
          if type(ngx.req.get_headers()["x-amz-test"]) == "table" then return ngx.exit(403) end
          ngx.print("DUP")
          return
        end
        if ngx.var.uri == "/hdr.bin" then
          -- Header-signed only.
          if ngx.var.http_authorization ~= "AWS4-HMAC-SHA256 good" then return ngx.exit(403) end
          ngx.print("HDR")
          return
        end
        if ngx.var.uri == "/expiring.bin" then
          -- Checks the presigned URL's expiry like S3 does.
          if sig ~= "good" or not args["X-Amz-Date"] then return ngx.exit(403) end
          local y, mo, d, h, mi, se = args["X-Amz-Date"]:match("(%d%d%d%d)(%d%d)(%d%d)T(%d%d)(%d%d)(%d%d)Z")
          local issued = os.time({ year = y, month = mo, day = d, hour = h, min = mi, sec = se })
          if os.time() > issued + tonumber(args["X-Amz-Expires"]) then return ngx.exit(403) end
          ngx.print("EXPIRING")
          return
        end
        if ngx.var.uri == "/sha.bin" then
          -- Header-signed request: S3 checks x-amz-content-sha256 and Date
          -- against the signature whether or not SignedHeaders lists them.
          if ngx.var.http_authorization ~= "AWS4-HMAC-SHA256 good" then return ngx.exit(403) end
          if ngx.var.http_x_amz_content_sha256 ~= "v1" then return ngx.exit(403) end
          if ngx.var.http_date ~= "d1" then return ngx.exit(403) end
          ngx.print("SHA")
          return
        end
        if ngx.var.uri == "/token.bin" then
          -- Header-signed request with a session token.
          if ngx.var.http_authorization ~= "AWS4-HMAC-SHA256 good" then return ngx.exit(403) end
          if ngx.var.http_x_amz_security_token ~= "t1" then return ngx.exit(403) end
          ngx.print("TOKEN")
          return
        end
        if ngx.var.uri == "/scoped.bin" then
          -- Exists only for the good credential; anyone else gets 404.
          if ngx.var.http_authorization == "AWS4-HMAC-SHA256 good"
              or (sig == "good" and args["X-Amz-Date"]) then
            ngx.print("SCOPED")
            return
          end
          return ngx.exit(404)
        end
        if ngx.var.uri ~= "/private.bin" then return ngx.exit(404) end
        if sig and not args["X-Amz-Date"] then return ngx.exit(400) end
        if sig == "good" or ngx.var.http_authorization == "AWS4-HMAC-SHA256 good" then
          if ngx.var.http_if_modified_since then return ngx.exit(304) end
          ngx.print("SECRET")
          return
        end
        return ngx.exit(403)
      }
    }
  }

  # Reports how many access checks the mock origin got for ?path=.
  server {
    listen $PORT_STATS;
    location / {
      content_by_lua_block {
        ngx.print(ngx.shared.checks:get(ngx.var.arg_path) or 0)
      }
    }
  }

$unsafe_map

  # The Nucleus LFT location, reduced to its cache identity, on the same zone.
  server {
    listen $PORT_LFT;
    location /omni/lft {
      set \$safe_range \$http_range;
      proxy_cache proxy_s3;
      proxy_cache_valid 200 206 1h;
      add_header X-Cache \$upstream_cache_status always;
$lft_lines
      proxy_pass http://127.0.0.1;
    }
  }

  # The S3 cache location, reduced to what decides cache identity and access.
  server {
    listen $PORT_PROXY;
    location / {
      set \$cache_ttl 60;
      set \$bucket_region "";
      set \$bucket_name \$host;
      set \$filtered_args "";
      set \$request_range \$http_range;
      set \$upstream_last_modified "";
      set \$disable_cache "0";
      proxy_cache proxy_s3;
      proxy_cache_valid 200 206 1h;
      add_header X-Cache \$upstream_cache_status always;
$key_lines
      access_by_lua_file /etc/lua/lua-access.lua;
      proxy_set_header Host \$host;
      proxy_pass http://\$host;
    }
  }
}
NGINX

docker run --rm -d --name "$CONT" -p "127.0.0.1:$PORT_PROXY:$PORT_PROXY" -p "127.0.0.1:$PORT_LFT:$PORT_LFT" \
  -p "127.0.0.1:$PORT_STATS:$PORT_STATS" \
  -v "$TMP/nginx.conf:/usr/local/openresty/nginx/conf/nginx.conf:ro" \
  -v "$TMP/lua:/etc/lua:ro" "$IMAGE" >/dev/null

base="http://127.0.0.1:$PORT_PROXY"
# Readiness on a path the origin answers 404, which is not cached, so the
# cases below start from an empty cache.
ready() { [ "$(curl -s -o /dev/null -w '%{http_code}' "$base/ready" 2>/dev/null)" = 404 ]; }
for _ in $(seq 1 25); do
  ready && break
  sleep 0.4
done
ready || fail "proxy did not come up"

now="$(date -u +%Y%m%dT%H%M%SZ)"
signed="X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=$now&X-Amz-Expires=3600&X-Amz-Signature"

# request <path?query> [curl args...] -> "status cache body"
request() {
  local url="$base$1"; shift
  local out hdr
  hdr="$TMP/h"
  out="$(curl -sS -D "$hdr" "$@" "$url")"
  printf '%s %s %s' \
    "$(awk 'NR==1{print $2}' "$hdr")" \
    "$(tr -d '\r' < "$hdr" | awk -F': ' 'tolower($1)=="x-cache"{print $2}')" \
    "$out"
}
expect() { # want, why, path, curl args...
  local want=$1 why=$2; shift 2
  local got
  got="$(request "$@")"
  # shellcheck disable=SC2254 # want is a glob pattern
  case "$got" in
    $want) printf '   ok  %-60s -> %s\n' "$1" "$got" ;;
    *) fail "$1: expected [$want], got [$got] -- $why" ;;
  esac
}

# checks <path> -> the number of access checks the origin got for path
checks() { curl -sS "http://127.0.0.1:$PORT_STATS/?path=$1"; }
expect_checks() { # path, want, why
  local got
  got="$(checks "$1")"
  [ "$got" = "$2" ] || fail "$1: expected $2 access checks upstream, got $got -- $3"
  printf '   ok  %-60s -> %s checks\n' "$1" "$got"
}

echo "1. a valid presigned request is served and cached"
expect "200 MISS SECRET" "first presigned fetch goes to the origin" "/private.bin?$signed=good"
expect "200 HIT SECRET"  "repeat presigned fetch is a cache hit"     "/private.bin?$signed=good"

echo "2. requests the origin would refuse never get the cached object"
expect "403 *"  "no signature: must not be served the presigned entry" "/private.bin"
expect "403 *"  "forged signature is checked upstream"                 "/private.bin?$signed=bad"
expect "400 *"  "malformed signature (origin 400) must not fall through to the cache" \
  "/private.bin?X-Amz-Signature=bad"
expect "403 *"  "wrong Authorization header is checked upstream" "/private.bin" -H 'Authorization: AWS4-HMAC-SHA256 bad'

echo "3. a valid Authorization header is served from the cache"
expect "200 HIT SECRET" "header-signed request shares the checked entry" "/private.bin" -H 'Authorization: AWS4-HMAC-SHA256 good'

echo "4. public objects are still shared without credentials"
expect "200 MISS PUBLIC" "first unsigned fetch of a public object" "/public.bin"
expect "200 HIT PUBLIC"  "repeat unsigned fetch is a cache hit"    "/public.bin"

echo "5. an authorization decision for one bucket does not answer for another"
expect "200 * ATTACKER" "presigned URL valid on a second bucket" "/private.bin?$signed=attacker" -H 'Host: 127.0.0.2'
expect "403 *" "the same URL against the first bucket is checked there" "/private.bin?$signed=attacker"

echo "6. a HEAD authorization is tied to the credential that earned it"
expect "200 *" "HEAD with a valid Authorization header" "/private.bin" -I -H 'Authorization: AWS4-HMAC-SHA256 good'
expect "403 *" "HEAD with another Authorization header is checked again" "/private.bin" -I -H 'Authorization: AWS4-HMAC-SHA256 bad'

echo "7. an LFT request cannot reach an S3 entry in the shared zone"
# Header values chosen so the old LFT key text equalled the S3 key of the
# cached private object: checked||127.0.0.1|GET|/private.bin||||
lft="http://127.0.0.1:$PORT_LFT/omni/lft/x"
got="$(curl -sS -o "$TMP/lft-body" -w '%{http_code}' \
  -H 'Nvcf-Nca-Id: checked||127.0.0.1' -H 'Omniverse-Content-Uid: /private.bin|||' "$lft")"
if grep -q SECRET "$TMP/lft-body"; then
  fail "LFT request with crafted headers was served the cached S3 object (status $got)"
fi
printf '   ok  crafted LFT headers did not reach the S3 entry (status %s)\n' "$got"
got="$(curl -sS -o /dev/null -D- -H 'Nvcf-Nca-Id: a|b' -H 'Omniverse-Content-Uid: u' "$lft" | tr -d '\r' \
  | awk -F': ' 'tolower($1)=="x-cache"{print $2}')"
[ "$got" = "BYPASS" ] || fail "a key part containing | must bypass the cache, got [$got]"
echo "   ok  a key part containing | bypasses the cache"

echo "8. a cached HEAD 404 decision still keeps the request away from the cache"
expect "200 *" "HEAD with the good credential is stored" "/scoped.bin" -I -H 'Authorization: AWS4-HMAC-SHA256 good'
expect "404 *" "first HEAD the origin answers 404 bypasses the cache" "/scoped.bin" -I -H 'Authorization: AWS4-HMAC-SHA256 other'
expect "404 *" "repeat header-signed HEAD is checked again and bypasses" "/scoped.bin" -I -H 'Authorization: AWS4-HMAC-SHA256 other'
expect "200 *" "presigned HEAD with the good signature" "/scoped.bin?$signed=good" -I
expect "404 *" "presigned HEAD the origin answers 404 bypasses the cache" "/scoped.bin?$signed=other" -I
before="$(checks /scoped.bin)"
expect "404 *" "repeat presigned HEAD reuses the 404 decision and still bypasses" "/scoped.bin?$signed=other" -I
expect_checks /scoped.bin "$before" "the repeat presigned HEAD must reuse the cached 404 decision"

echo "9. an Authorization header after 100 other headers is still seen"
many=()
for i in $(seq 1 100); do many+=(-H "X-Pad-$i: x"); done
expect "200 * SECRET" "credentialed request is checked, not treated as public" \
  "/private.bin" "${many[@]}" -H 'Authorization: AWS4-HMAC-SHA256 good'
expect "403 *" "no signature: must not be served what that request fetched" "/private.bin"

echo "10. a decision made with an SSE-C key does not answer a request without it"
expect "200 MISS SSEC" "presigned SSE-C GET with the customer key" "/ssec.bin?$signed=good" \
  -H 'x-amz-server-side-encryption-customer-key: k1'
expect "200 HIT SSEC" "the same request again is a cache hit" "/ssec.bin?$signed=good" \
  -H 'x-amz-server-side-encryption-customer-key: k1'
expect "400 *" "the same URL without the key is checked upstream" "/ssec.bin?$signed=good"
expect "400 *" "the same URL with another key is checked upstream" "/ssec.bin?$signed=good" \
  -H 'x-amz-server-side-encryption-customer-key: k2'

echo "11. a decision covers the headers a presigned URL signs"
expect "200 MISS SIGNEDHDR" "presigned GET with its signed header" \
  "/signed-header.bin?X-Amz-SignedHeaders=host%3Bx-custom&$signed=good" -H 'X-Custom: v1'
expect "403 *" "the same URL without the signed header is checked upstream" \
  "/signed-header.bin?X-Amz-SignedHeaders=host%3Bx-custom&$signed=good"

echo "12. a HEAD decision is tied to the session token that earned it"
expect "200 *" "HEAD with the right session token" "/token.bin" -I \
  -H 'Authorization: AWS4-HMAC-SHA256 good' -H 'X-Amz-Security-Token: t1'
expect "403 *" "HEAD with another session token is checked again" "/token.bin" -I \
  -H 'Authorization: AWS4-HMAC-SHA256 good' -H 'X-Amz-Security-Token: t2'

echo "13. a HEAD decision covers headers S3 checks without them being listed"
expect "200 *" "HEAD with the signed content hash and date" "/sha.bin" -I \
  -H 'Authorization: AWS4-HMAC-SHA256 good' -H 'x-amz-content-sha256: v1' -H 'Date: d1'
expect "403 *" "HEAD with another content hash is checked again" "/sha.bin" -I \
  -H 'Authorization: AWS4-HMAC-SHA256 good' -H 'x-amz-content-sha256: v2' -H 'Date: d1'
expect "403 *" "HEAD with another Date is checked again" "/sha.bin" -I \
  -H 'Authorization: AWS4-HMAC-SHA256 good' -H 'x-amz-content-sha256: v1' -H 'Date: d2'

echo "14. range GETs of one presigned URL share one decision"
# The decision is keyed on the URL (signature included), the session token
# and the SSE-C headers, not on User-Agent, Referer or Date, so the chunks
# of one object share it whichever client sends them. A bucket policy that
# tests aws:UserAgent or aws:Referer is therefore not re-checked for a
# presigned URL that already passed (a documented limitation).
expect "20[06] *" "first range GET of the presigned URL is checked upstream" "/ranged.bin?$signed=good" \
  -H 'Range: bytes=0-5' -A 'client/1' -H 'Date: Thu, 03 Dec 2026 10:00:00 GMT'
expect "20[06] *" "second range GET from another client reuses the decision" "/ranged.bin?$signed=good" \
  -H 'Range: bytes=6-12' -A 'client/2' -H 'Date: Thu, 03 Dec 2026 10:00:01 GMT' -H 'Referer: https://other.example/'
expect "20[06] *" "a HEAD for the same presigned URL is checked once" "/ranged.bin?$signed=good" -I -A 'client/1'
expect "20[06] *" "a second HEAD from another client reuses that decision" "/ranged.bin?$signed=good" -I -A 'client/2'
expect_checks /ranged.bin 2 "one check for the GETs and one for the HEADs"

echo "15. a presigned HEAD decision does not outlive the URL"
short="X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=$(date -u +%Y%m%dT%H%M%SZ)&X-Amz-Expires=5&X-Amz-Signature=good"
expect "200 *" "HEAD with a URL valid for 5 seconds" "/expiring.bin?$short" -I
sleep 6
expect "403 *" "the same HEAD 6 seconds later is checked upstream" "/expiring.bin?$short" -I

echo "16. header-signed requests are each checked upstream"
expect "200 *" "HEAD with a valid Authorization header" "/hdr.bin" -I -H 'Authorization: AWS4-HMAC-SHA256 good'
expect "200 *" "the same HEAD again is checked again" "/hdr.bin" -I -H 'Authorization: AWS4-HMAC-SHA256 good'
expect_checks /hdr.bin 2 "a header-signed HEAD decision must not be reused"
expect "200 MISS HDR" "header-signed GET is checked, then fetched and cached" "/hdr.bin" -H 'Authorization: AWS4-HMAC-SHA256 good'
expect "200 HIT HDR" "the same GET is checked again, then served from the cache" "/hdr.bin" -H 'Authorization: AWS4-HMAC-SHA256 good'
expect_checks /hdr.bin 4 "every header-signed request goes upstream"
expect "403 *" "a bad Authorization header is refused" "/hdr.bin" -I -H 'Authorization: AWS4-HMAC-SHA256 bad'

echo "17. a presigned decision is tied to its SSE-C key MD5 and session token"
expect "200 * SSEC" "presigned SSE-C GET with the key and its MD5" "/ssec.bin?$signed=good" \
  -H 'x-amz-server-side-encryption-customer-key: k1' -H 'x-amz-server-side-encryption-customer-key-md5: m1'
expect "400 *" "the same URL with another key MD5 is checked upstream" "/ssec.bin?$signed=good" \
  -H 'x-amz-server-side-encryption-customer-key: k1' -H 'x-amz-server-side-encryption-customer-key-md5: m2'
expect "200 MISS PTOKEN" "presigned GET with its session token" "/ptoken.bin?$signed=good" -H 'X-Amz-Security-Token: t1'
expect "200 HIT PTOKEN" "the same request again is a cache hit" "/ptoken.bin?$signed=good" -H 'X-Amz-Security-Token: t1'
expect "403 *" "the same URL with another session token is checked upstream" "/ptoken.bin?$signed=good" \
  -H 'X-Amz-Security-Token: t2'
expect "403 *" "the same URL without the session token is checked upstream" "/ptoken.bin?$signed=good"
expect "200 *" "presigned HEAD with its session token" "/ptoken.bin?$signed=good" -I -H 'X-Amz-Security-Token: t1'
expect "403 *" "presigned HEAD with another session token is checked again" "/ptoken.bin?$signed=good" -I \
  -H 'X-Amz-Security-Token: t2'

echo "18. a presigned decision covers every x-amz-* header and the raw Host header"
owner="/owner.bin?X-Amz-SignedHeaders=host&$signed=good"
expect "200 MISS OWNER" "presigned GET that signs only host" "$owner"
expect "200 HIT OWNER" "the same request again is a cache hit" "$owner"
expect "403 *" "the same URL with another expected bucket owner is checked upstream" "$owner" \
  -H 'x-amz-expected-bucket-owner: 444455556666'
expect "400 *" "the same URL with an SSE header on a read is checked upstream" "$owner" \
  -H 'x-amz-server-side-encryption: AES256'
expect "200 HIT OWNER" "the matching expected bucket owner still gets its own decision" "$owner" \
  -H 'x-amz-expected-bucket-owner: 111122223333'
hostsig="/hostsig.bin?X-Amz-SignedHeaders=host&$signed=good"
expect "200 MISS HOSTSIG" "presigned GET with the Host it was signed for" "$hostsig"
expect "200 HIT HOSTSIG" "the same request again is a cache hit" "$hostsig"
expect "403 *" "the same URL with another port in Host is checked upstream" "$hostsig" -H 'Host: 127.0.0.1:8443'

echo "19. a repeated header does not share a decision with one comma-joined value"
dup="/dup.bin?$signed=good"
expect "200 MISS DUP" "presigned GET with one x-amz-test value a,b" "$dup" -H 'x-amz-test: a,b'
expect "200 HIT DUP" "the same request again is a cache hit" "$dup" -H 'x-amz-test: a,b'
before="$(checks /dup.bin)"
expect "403 *" "x-amz-test sent twice as a and b is checked upstream" "$dup" -H 'x-amz-test: a' -H 'x-amz-test: b'
expect_checks /dup.bin "$((before + 1))" "the repeated header must not reuse the comma-joined decision"

echo "PASS: the S3 cache serves cached objects only to requests the origin accepts"
