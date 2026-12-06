#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# global.nvcaOperator.agent.utilsHAMode is passed to the nvca-operator chart only when set, and an unknown mode fails
# the render.

set -euo pipefail

stack_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work_dir="$(mktemp -d)"
cluster_name="utils-ha-mode"
trap 'rm -rf "${work_dir}"' EXIT

fail() {
  echo "utils-ha-mode: $*" >&2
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

# read_mode prints agent.utilsHAMode from a rendered values file, or an empty line when it is unset. A yq failure fails
# the test instead of reading as unset.
read_mode() {
  local mode
  mode="$(yq -r '.agent.utilsHAMode // ""' "$1")" || fail "yq could not read $1"
  printf '%s\n' "${mode}"
}

default_values="${work_dir}/default-values.yaml"
render_values "${default_values}"
mode="$(read_mode "${default_values}")"
test "${mode}" = "" || fail "agent.utilsHAMode must be left to the chart default unless set, got '${mode}'"

null_state="${work_dir}/null-state.yaml"
printf '%s\n' 'global:' '  nvcaOperator:' '    agent:' '      utilsHAMode: ~' >"${null_state}"
null_values="${work_dir}/null-values.yaml"
render_values "${null_values}" --state-values-file "${null_state}" ||
  fail "a null utilsHAMode must render with the chart default"
mode="$(read_mode "${null_values}")"
test "${mode}" = "" || fail "a null utilsHAMode must be left to the chart default, got '${mode}'"

# Each row is "<value set>:<value the chart receives>".
for row in none:none preferred:preferred enforced:enforced Preferred:preferred " enforced :enforced"; do
  input="${row%:*}"
  want="${row##*:}"
  ha_values="${work_dir}/ha-${want}-values.yaml"
  render_values "${ha_values}" --state-values-set "global.nvcaOperator.agent.utilsHAMode=${input}"
  mode="$(read_mode "${ha_values}")"
  test "${mode}" = "${want}" ||
    fail "utilsHAMode='${input}' must reach the nvca-operator chart as '${want}', got '${mode}'"
done

bad_err="${work_dir}/ha-bad.err"
if render_values "${work_dir}/ha-bad-values.yaml" --state-values-set global.nvcaOperator.agent.utilsHAMode=always \
  2>"${bad_err}"; then
  fail "an unknown utilsHAMode must fail the render"
fi
grep -qF 'global.nvcaOperator.agent.utilsHAMode must be none, preferred or enforced, got "always"' "${bad_err}" ||
  fail "an unknown utilsHAMode must fail with the template's mode check, got: $(cat "${bad_err}")"

# A non-string value is refused, not turned into the chart default.
for bad in false 0; do
  bad_state="${work_dir}/ha-${bad}-state.yaml"
  printf '%s\n' 'global:' '  nvcaOperator:' '    agent:' "      utilsHAMode: ${bad}" >"${bad_state}"
  if render_values "${work_dir}/ha-${bad}-values.yaml" --state-values-file "${bad_state}" 2>"${bad_err}"; then
    fail "utilsHAMode: ${bad} must fail the render"
  fi
  grep -qF "global.nvcaOperator.agent.utilsHAMode must be a string (none, preferred or enforced), got ${bad}" "${bad_err}" ||
    fail "utilsHAMode: ${bad} must fail with the type check, got: $(cat "${bad_err}")"
done

echo "utils-ha-mode: ok"
