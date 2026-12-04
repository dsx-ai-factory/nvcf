#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Verify the proxy cache keeps credentialed responses away from requests that
# carry no credentials:
#
#   - S3: lua-access.lua checks every credentialed request upstream and lets
#     an unsigned GET through unchecked. The cache key leads with
#     $cache_auth_scope, which the hook sets to "public" only for that
#     unchecked case, so an unsigned request cannot be served an object that
#     was fetched with a signature. tests/s3-access-runtime-test.sh runs the
#     behaviour itself.
#   - Nucleus generic forward proxy: a request with an Authorization header
#     neither reads from nor writes to the cache. proxy_cache_bypass alone
#     skips only the read.
# shellcheck disable=SC2016 # nginx variables in literal patterns
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
OUT_FILE="$(mktemp)"
trap 'rm -f "${OUT_FILE}"' EXIT

cd "${ROOT_DIR}"
helm template c ./deploy > "${OUT_FILE}"

fail() { echo "FAILED: $*" >&2; exit 1; }
has() { grep -F -q -- "$1" "${OUT_FILE}" || fail "expected pattern not found: $1"; }

echo "Checking the S3 cache key is partitioned by auth scope..."
has 'set $cache_auth_scope "checked";'
has 'proxy_cache_key s3|$cache_auth_scope|$bucket_region|$bucket_name|'
has 'ngx.var.cache_auth_scope = "public"'

echo "Checking the S3 access hook refuses the cache when the upstream does not grant access..."
has 'res.status ~= ngx.HTTP_OK and res.status ~= ngx.HTTP_NOT_MODIFIED'

echo "Checking the HEAD invalidation uses the access hook's decision key..."
has 'ngx.ctx.auth_decision_key = key'
has 'local auth_key = ngx.ctx.auth_decision_key'
if grep -F -q 'head_request_cache:delete(ngx.var.request_uri)' "${OUT_FILE}"; then
  fail "HEAD invalidation still deletes by request URI"
fi

echo "Checking header-signed S3 requests never share an access decision..."
has 'if is_header_signed() then'
has 'local key = auth_decision_key()'

echo "Checking authenticated Nucleus forward-proxy responses are not stored..."
has 'proxy_cache_bypass $http_authorization_present $cache_key_unsafe;'
has 'proxy_no_cache $http_authorization_present $cache_key_unsafe;'

echo "Checking every key in a shared zone starts with its own namespace..."
# proxy_s3 holds S3 and Nucleus entries and proxy_ngc holds NGC and Hugging
# Face entries. Without a fixed leading namespace, caller-chosen header values
# can make one location's key equal another's.
for ns in s3 lft nucleus ngc hf hfcdn; do
  has "proxy_cache_key ${ns}|"
done
keys="$(grep -E '^[[:space:]]*proxy_cache_key ' "${OUT_FILE}" | grep -v -E 'proxy_cache_key +\$target_host' || true)"
unprefixed="$(printf '%s\n' "${keys}" | grep -v -E 'proxy_cache_key (s3|lft|nucleus|ngc|hf|hfcdn)\|' || true)"
[ -z "${unprefixed}" ] || fail "cache keys without a namespace: ${unprefixed}"

echo "Checking header-derived key parts cannot carry the key delimiter..."
has 'map "$http_nvcf_nca_id$http_omniverse_content_uid$http_if_match$http_range$uri" $cache_key_unsafe'
has 'proxy_cache_bypass $disable_cache $cache_key_unsafe;'
has 'proxy_no_cache $disable_cache $cache_key_unsafe;'
has 'proxy_cache_bypass $cache_key_unsafe;'
has 'proxy_no_cache $cache_key_unsafe;'

echo "Proxy cache auth checks passed."
