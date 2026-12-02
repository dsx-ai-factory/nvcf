#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# The nvcf-ui backend forwards only read-only calls, so the service tokens it
# attaches must not carry mutation scopes. It makes no NVCT calls at all.

set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
addon="$script_dir/../addons/nvcf-ui/setup_nvcf-ui.sh"
work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT

mkdir -p "$work_dir/bin" "$work_dir/state"
cat >"$work_dir/bin/bao" <<'STUB'
#!/usr/bin/env bash
if [ "$1" = "write" ] && [ "${!#}" = "-" ]; then
  cat >"$BAO_STATE/$(printf '%s' "$2" | tr '/' '_')"
fi
STUB
chmod +x "$work_dir/bin/bao"
export PATH="$work_dir/bin:$PATH"
export BAO_STATE="$work_dir/state"
export OPENBAO_SERVER_INTERNAL_URL="http://openbao.test:8200"
export OPENBAO_JWT_ISSUER="https://kubernetes.test"

fail() {
  echo "nvcf-ui-scopes: $*" >&2
  exit 1
}

( bash -c "source '$addon'" ) >"$work_dir/out.log" 2>&1 ||
  { cat "$work_dir/out.log" >&2; fail "the addon failed"; }

scopes() {
  local role="$BAO_STATE/$1"
  [ -s "$role" ] || fail "role $1 was not written"
  jq -c '.claims.scopes | sort' "$role"
}

nvcf=$(scopes services_nvcf-api_jwt_roles_nvcf-ui)
[ "$nvcf" = '["account_setup","admin:deploy_function","admin:list_functions","admin:list_functions_details"]' ] ||
  fail "nvcf-ui NVCF role has scopes $nvcf"

nvct=$(scopes services_nvct-api_jwt_roles_nvcf-ui)
[ "$nvct" = '[]' ] || fail "nvcf-ui NVCT role has scopes $nvct"

echo "nvcf-ui-scopes: all checks passed"
