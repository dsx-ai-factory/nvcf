#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Test that the self-managed NVCFBackend ConfigMap carries the NATS token
# transport settings only when they are enabled.

set -euo pipefail

chart_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
chart="${chart_root}/nvca-operator"
work_dir="$(mktemp -d)"
trap 'rm -rf "${work_dir}"' EXIT

fail() {
  echo "nats-token-transport-values: $*" >&2
  exit 1
}

# render_dto [helm args...] writes the self-managed cluster DTO.
render_dto() {
  helm template nvca-operator "${chart}" \
    --namespace nvca-operator \
    --values "${chart_root}/values.local.yml" \
    "$@" >"${work_dir}/manifest.yaml"
  yq -r 'select(.kind == "ConfigMap" and .metadata.name == "nvcfbackend-self-managed") |
    .data["cluster-dto.yaml"]' "${work_dir}/manifest.yaml" >"${work_dir}/cluster-dto.yaml"
  test -s "${work_dir}/cluster-dto.yaml" || fail "self-managed cluster DTO not rendered"
}

agent_value() {
  yq -r ".agent.$1" "${work_dir}/cluster-dto.yaml"
}

render_dto
for key in natsAllowPlaintextTokenAuth natsRequireSecureTokenTransport; do
  got="$(agent_value "${key}")"
  test "${got}" = "null" || fail "${key} must be omitted by default, got: ${got}"
done

render_dto \
  --set selfManaged.natsAllowPlaintextTokenAuth=true \
  --set selfManaged.natsRequireSecureTokenTransport=true
for key in natsAllowPlaintextTokenAuth natsRequireSecureTokenTransport; do
  got="$(agent_value "${key}")"
  test "${got}" = "true" || fail "${key} must be rendered when enabled, got: ${got}"
done

if helm template nvca-operator "${chart}" \
  --namespace nvca-operator \
  --values "${chart_root}/values.local.yml" \
  --set-string selfManaged.natsRequireSecureTokenTransport=yes >/dev/null 2>&1; then
  fail "schema must reject a non-boolean natsRequireSecureTokenTransport"
fi

echo "nats-token-transport-values: ok"
