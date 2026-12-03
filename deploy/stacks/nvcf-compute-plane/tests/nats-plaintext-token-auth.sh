#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Test that global.nvcaOperator.selfManaged.natsAllowPlaintextTokenAuth from
# the environment decides the operator value, including when it is false and
# the registration values set it to true.

set -euo pipefail

stack_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work_dir="$(mktemp -d)"
cluster_name="nats-plaintext"
trap 'rm -rf "${work_dir}"' EXIT

fail() {
  echo "nats-plaintext-token-auth: $*" >&2
  exit 1
}

printf '%s\n' \
  "clusterName: ${cluster_name}" \
  'clusterID: fixture-cluster-id' \
  'clusterGroupID: fixture-cluster-group-id' \
  'selfManaged:' \
  '  natsURL: nats://nats.example.invalid:4222' \
  '  natsAllowPlaintextTokenAuth: true' >"${work_dir}/${cluster_name}-register-values.yaml"

render_value() {
  local output_file="${work_dir}/values-$1.yaml"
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
  yq -r '.selfManaged.natsAllowPlaintextTokenAuth' "${output_file}"
}

got="$(render_value default)"
test "${got}" = "false" ||
  fail "environment false must override registration true, got: ${got}"

got="$(render_value enabled --state-values-set global.nvcaOperator.selfManaged.natsAllowPlaintextTokenAuth=true)"
test "${got}" = "true" || fail "environment true must enable it, got: ${got}"

echo "nats-plaintext-token-auth: ok"
