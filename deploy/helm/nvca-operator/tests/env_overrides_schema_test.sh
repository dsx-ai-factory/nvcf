#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# The operator decodes agent.functionEnvOverrides and agent.taskEnvOverrides as
# string maps, so a YAML bool or number used to pass `helm install` and then
# stop the operator. Asserts the schema rejects such values at render time and
# still accepts strings.

set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
  echo "env-overrides-schema: $*" >&2
  exit 1
}

render() {
  local manifest="$1"
  shift
  helm template nvca-operator "${repo_root}/nvca-operator" \
    --set-string "ngcConfig.serviceKey=test-service-key" \
    --namespace nvca-operator \
    --set-string ngcConfig.clusterSource=self-managed \
    --values "${repo_root}/nvca-operator/values.yaml" \
    --values "${repo_root}/values.release-sbom.yaml" \
    --set-string selfManaged.icmsServiceURL=http://icms.example.invalid:8080 \
    --set-string selfManaged.revalServiceURL=http://reval.example.invalid:8080 \
    --set-string selfManaged.natsURL=nats://nats.example.invalid:4222 \
    "$@" \
    > "${manifest}"
}

assert_rejected() {
  local name="$1"
  shift
  if render "${tmp_dir}/${name}.yaml" "$@" 2>"${tmp_dir}/${name}.err"; then
    fail "${name}: the render must fail"
  fi
  # Helm versions word the schema error differently.
  grep -qE "Expected: string|want string" "${tmp_dir}/${name}.err" ||
    fail "${name}: unexpected error: $(tail -3 "${tmp_dir}/${name}.err")"
}

assert_rejected function-bool --set agent.functionEnvOverrides.PYLON_READINESS_GATE=false
assert_rejected function-number --set agent.functionEnvOverrides.PYLON_BRINGUP_WARMUP_TIMEOUT_MS=60000
assert_rejected task-bool --set agent.taskEnvOverrides.SOME_SWITCH=true

render "${tmp_dir}/set-string.yaml" --set-string agent.functionEnvOverrides.PYLON_READINESS_GATE=false ||
  fail "a string override set with --set-string must render"

printf 'agent:\n  functionEnvOverrides:\n    PYLON_READINESS_GATE: "false"\n  taskEnvOverrides:\n    SOME_SWITCH: "true"\n' \
  >"${tmp_dir}/quoted-values.yaml"
render "${tmp_dir}/quoted.yaml" --values "${tmp_dir}/quoted-values.yaml" ||
  fail "quoted string overrides in a values file must render"

echo "env-overrides-schema: all checks passed"
