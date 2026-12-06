#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# security.delegatedWorkerTokens.enabled or a utils HA mode (preferred or enforced) adds the DelegatedWorkerTokens NVCA
# feature gate, and only then.

set -euo pipefail

stack_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work_dir="$(mktemp -d)"
cluster_name="delegated-worker-tokens"
trap 'rm -rf "${work_dir}"' EXIT

fail() {
  echo "delegated-worker-tokens: $*" >&2
  exit 1
}

printf '%s\n' \
  "clusterName: ${cluster_name}" \
  'clusterID: fixture-cluster-id' \
  'clusterGroupID: fixture-cluster-group-id' \
  'selfManaged:' \
  '  region: fixture-region' \
  '  icmsServiceURL: http://icms.example.invalid:8080' \
  '  revalServiceURL: http://reval.example.invalid:8080' \
  '  natsURL: nats://nats.example.invalid:4222' >"${work_dir}/${cluster_name}-register-values.yaml"

render_values() {
  local output_file="$1"
  shift
  HELMFILE_ENV=base \
    CLUSTER_NAME="${cluster_name}" \
    NCA_ID=fixture-nca \
    OUTPUT_DIR="${work_dir}" \
    helmfile \
      --file "${stack_dir}/helmfile.d/02-nvca.yaml.gotmpl" \
      --environment default \
      "$@" \
      --selector name=nvca-operator \
      write-values \
      --output-file-template "${output_file}" >/dev/null
}

has_gate() {
  yq -r ".selfManaged.featureGateValues | any_c(. == \"$2\")" "$1"
}

default_values="${work_dir}/default-values.yaml"
render_values "${default_values}"
test "$(has_gate "${default_values}" DelegatedWorkerTokens)" = "false" ||
  fail "DelegatedWorkerTokens must be off by default"
test "$(has_gate "${default_values}" DynamicGPUDiscovery)" = "true" ||
  fail "default gates were not rendered"

enabled_values="${work_dir}/enabled-values.yaml"
render_values "${enabled_values}" --state-values-set security.delegatedWorkerTokens.enabled=true
test "$(has_gate "${enabled_values}" DelegatedWorkerTokens)" = "true" ||
  fail "security.delegatedWorkerTokens.enabled=true did not add the DelegatedWorkerTokens gate"
test "$(has_gate "${enabled_values}" DynamicGPUDiscovery)" = "true" ||
  fail "enabling delegated worker tokens dropped the default gates"

opt_out_values="${work_dir}/opt-out-values.yaml"
opt_out_file="${work_dir}/opt-out.yaml"
printf '%s\n' \
  'security:' \
  '  delegatedWorkerTokens:' \
  '    enabled: true' \
  'global:' \
  '  nvcaOperator:' \
  '    selfManaged:' \
  '      featureGateValues:' \
  '        - -DelegatedWorkerTokens' >"${opt_out_file}"
render_values "${opt_out_values}" --state-values-file "${opt_out_file}"
test "$(has_gate "${opt_out_values}" DelegatedWorkerTokens)" = "false" ||
  fail "-DelegatedWorkerTokens in featureGateValues did not opt out"

test "$(yq -r '.agent.utilsHAMode // ""' "${default_values}")" = "" ||
  fail "agent.utilsHAMode must be left to the chart default unless set"

for mode in preferred enforced; do
  ha_values="${work_dir}/ha-${mode}-values.yaml"
  render_values "${ha_values}" --state-values-set "global.nvcaOperator.agent.utilsHAMode=${mode}"
  test "$(has_gate "${ha_values}" DelegatedWorkerTokens)" = "true" ||
    fail "utilsHAMode=${mode} did not add the DelegatedWorkerTokens gate"
  test "$(yq -r '.agent.utilsHAMode' "${ha_values}")" = "${mode}" ||
    fail "utilsHAMode=${mode} was not passed to the nvca-operator chart"
done

ha_none_values="${work_dir}/ha-none-values.yaml"
render_values "${ha_none_values}" --state-values-set global.nvcaOperator.agent.utilsHAMode=none
test "$(has_gate "${ha_none_values}" DelegatedWorkerTokens)" = "false" ||
  fail "utilsHAMode=none must not add the DelegatedWorkerTokens gate"

if render_values "${work_dir}/ha-bad-values.yaml" --state-values-set global.nvcaOperator.agent.utilsHAMode=always 2>/dev/null; then
  fail "an unknown utilsHAMode must fail the render"
fi

echo "delegated-worker-tokens: all checks passed"
