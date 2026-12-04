#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Test how the NATS token transport settings reach the nvca-operator values.
# A value under global.nvcaOperator.selfManaged in the environment wins when it
# is set, including false. When the environment leaves it unset, the value from
# the registration values file applies.

set -euo pipefail

stack_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work_dir="$(mktemp -d)"
cluster_name="nats-plaintext"
trap 'rm -rf "${work_dir}"' EXIT

fail() {
  echo "nats-plaintext-token-auth: $*" >&2
  exit 1
}

# write_registration KEY VALUE writes registration values that set
# selfManaged.KEY to VALUE, or leave it out when VALUE is empty.
write_registration() {
  local key="$1" value="$2"
  {
    printf '%s\n' \
      "clusterName: ${cluster_name}" \
      'clusterID: fixture-cluster-id' \
      'clusterGroupID: fixture-cluster-group-id' \
      'selfManaged:' \
      '  natsURL: nats://nats.example.invalid:4222'
    if [[ -n "${value}" ]]; then
      printf '  %s: %s\n' "${key}" "${value}"
    fi
  } >"${work_dir}/${cluster_name}-register-values.yaml"
}

# render_value KEY [helmfile args...] prints selfManaged.KEY from the rendered
# nvca-operator values, or "null" when it is not set.
render_value() {
  local key="$1"
  shift
  local output_file="${work_dir}/values.yaml"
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
  yq -r ".selfManaged.${key}" "${output_file}"
}

# expect KEY REGISTRATION_VALUE ENVIRONMENT_VALUE WANT
expect() {
  local key="$1" registration="$2" environment="$3" want="$4"
  local args=()
  write_registration "${key}" "${registration}"
  if [[ -n "${environment}" ]]; then
    args=(--state-values-set "global.nvcaOperator.selfManaged.${key}=${environment}")
  fi
  local got
  got="$(render_value "${key}" ${args[@]+"${args[@]}"})"
  test "${got}" = "${want}" ||
    fail "${key}: registration=${registration:-unset} environment=${environment:-unset}: want ${want}, got ${got}"
}

for key in natsAllowPlaintextTokenAuth natsRequireSecureTokenTransport; do
  # The environment leaves the setting unset, so registration values apply.
  expect "${key}" true "" true
  expect "${key}" false "" false
  expect "${key}" "" "" null
  # An environment value wins over the registration values.
  expect "${key}" true false false
  expect "${key}" false true true
  expect "${key}" "" true true
done

echo "nats-plaintext-token-auth: ok"
